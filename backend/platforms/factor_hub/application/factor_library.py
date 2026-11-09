"""Explicit revision publication and replay for independently validated F1 factors."""
import asyncio
from datetime import datetime
import json

from platforms.data_hub.domain.data_use import DataUse
from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict,decoded
from platforms.factor_hub.domain.evaluation import VALIDATOR_VERSION
from platforms.factor_hub.domain.registered_evaluation import evaluate_formula
from platforms.factor_hub.domain.mining_contracts import canonical_hash,RUNTIME_POLICY
from platforms.factor_hub.domain.registry import formula_identity
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID,PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7


class FactorLibrary:
    def __init__(self,repository,artifacts,snapshots):
        self.repository,self.artifacts,self.snapshots=repository,artifacts,snapshots

    async def list(self,*,offset=0,limit=20):
        pool=await self.repository.pool()
        rows=await pool.fetch("""select fd.factor_id,fd.canonical_name,fd.formula_text,fd.engine_id,fr.revision,fr.state,
            fr.validation_state,fr.validation_origin,report.validation_id,report.report_scope,report.passed,fr.created_at
            from factor.factor_definitions fd join factor.factor_revisions fr using(factor_id)
            left join lateral (select validation_id,report_scope,passed from factor.factor_validation_reports
                where factor_id=fr.factor_id and factor_revision=fr.revision order by created_at desc,validation_id limit 1) report on true
            where fd.tenant_id=$1::uuid and fd.engine_id in ('template_search_v1','alpha_master_rl_qualified_v1','factor_combination_v1')
            order by fr.created_at desc,fd.factor_id,fr.revision desc offset $2 limit $3""",LOCAL_TENANT_ID,offset,limit)
        total=await pool.fetchval("""select count(*) from factor.factor_definitions fd join factor.factor_revisions fr using(factor_id)
            where fd.tenant_id=$1::uuid and fd.engine_id in ('template_search_v1','alpha_master_rl_qualified_v1','factor_combination_v1')""",LOCAL_TENANT_ID)
        return {"items":[self._json(row) for row in rows],"offset":offset,"limit":limit,"total":total}

    async def _revision(self,factor_id,revision,report_id=None,*,connection=None):
        pool=connection if connection is not None else await self.repository.pool()
        row=await pool.fetchrow("""select fd.factor_id,fd.formula_hash,fd.formula_text,fd.engine_id,fd.evaluator_version,
            fd.feature_hash,fd.operator_hash,fr.revision,fr.state,fr.validation_state,fr.validation_origin,
            fr.execution_definition,fr.mapping_json,fr.metrics as revision_metrics,fr.dataset_snapshot_id,
            report.validation_id,report.validator_engine,report.metrics as report_metrics,report.passed,
            report.report_artifact_id,report.report_hash,report.protocol_version,report.report_scope,report.selection_hash,
            report.trial_count,pub.publication_id,pub.validation_id as published_report_id,pub.state as publication_state
            from factor.factor_definitions fd join factor.factor_revisions fr using(factor_id)
            left join lateral (select * from factor.factor_validation_reports where factor_id=fr.factor_id
                and factor_revision=fr.revision and ($3::uuid is null or validation_id=$3::uuid)
                order by created_at desc,validation_id limit 1) report on true
            left join factor.factor_publications pub on pub.factor_id=fr.factor_id and pub.factor_revision=fr.revision and pub.channel='RESEARCH'
            where fd.tenant_id=$4::uuid and fd.factor_id=$1::uuid and fr.revision=$2""",factor_id,revision,report_id,LOCAL_TENANT_ID)
        if row is None:
            raise MiningConflict("factor revision was not found")
        return dict(row)

    async def inspect(self,factor_id,revision):
        row=await self._revision(factor_id,revision)
        value=self._json(row)
        try:
            proof=await self._verify_publication(row)
            value.update(can_publish=True,publication_reasons=[],proof=proof)
        except Exception as exc:
            # Details stay readable when rights or storage availability change.
            value.update(can_publish=False,publication_reasons=[getattr(exc,"code",type(exc).__name__)])
        return value

    async def references(self,factor_id,revision,*,offset=0,limit=20):
        await self._revision(factor_id,revision)
        pool=await self.repository.pool()
        query="""with refs as (
            select 'USER_STRATEGY' as kind,r.strategy_id,r.strategy_revision,r.alias,s.name,s.state
              from strategy.user_strategy_factor_references r join strategy.strategies s using(strategy_id)
             where r.factor_id=$1::uuid and r.factor_revision=$2 and s.tenant_id=$3::uuid
            union all
            select 'LEGACY_FACTOR_STRATEGY',r.strategy_id,r.revision,null::text,s.name,s.state
              from strategy.strategy_revisions r join strategy.strategies s using(strategy_id)
             where r.factor_id=$1::uuid and r.factor_revision=$2 and s.tenant_id=$3::uuid)
        """
        rows=await pool.fetch(query+"select * from refs order by strategy_id,strategy_revision,kind,alias offset $4 limit $5",
            factor_id,revision,LOCAL_TENANT_ID,offset,limit)
        total=await pool.fetchval(query+'select count(*) from refs',factor_id,revision,LOCAL_TENANT_ID)
        return {'items':[self._json(row) for row in rows],'total':total,'offset':offset,'limit':limit}

    async def _verify(self,row):
        try:
            return await self._verify_evidence(row)
        except (ValueError,KeyError,TypeError,OSError) as exc:
            raise MiningConflict("factor evidence is missing, corrupt or incompatible") from exc

    async def _verify_evidence(self,row):
        if (row["engine_id"] not in {"template_search_v1","alpha_master_rl_qualified_v1","factor_combination_v1"} or row["validation_origin"]!="F1_INDEPENDENT"
                or row["state"] not in {"VALIDATED","PUBLISHED"} or row["validation_state"]!="PASSED"
                or not row["passed"] or row["report_scope"]!="FORMAL_RESEARCH" or row["protocol_version"]!="f1-validation-v1"
                or row["validator_engine"]!=VALIDATOR_VERSION or row["validation_id"] is None):
            raise MiningConflict("factor revision requires a passed formal independent report and supported versions")
        definition=decoded(row["execution_definition"])
        if (formula_identity(definition)!=row["formula_hash"] or any(definition[key]!=row[key]
                for key in ("engine_id","evaluator_version","feature_hash","operator_hash"))):
            raise MiningConflict("factor execution definition is incompatible with its registered identity")
        snapshot=await self.snapshots.authorize(str(row["dataset_snapshot_id"]),DataUse.FACTOR)
        if definition['engine_id']=='factor_combination_v1':
            for component in definition['components']:
                child,proof=await self.load_reference(component['factor_id'],component['revision'])
                if proof['formula_hash']!=component['formula_hash'] or decoded(child['execution_definition'])!=component['definition']:
                    raise MiningConflict('Combination component no longer matches its frozen revision')
                original=await self.snapshots.authorize(str(child['dataset_snapshot_id']),DataUse.FACTOR)
                from platforms.factor_hub.domain.factor_combination import compatible_sources
                compatible_sources(original,snapshot)
                if datetime.fromisoformat(original['end_at'])>=datetime.fromisoformat(snapshot['start_at']):
                    raise MiningConflict('Component study must precede the entire combination input')
        metrics=decoded(row["revision_metrics"])
        run=await self.repository.get(metrics["run_id"])
        if (run is None or run["state"]!="SUCCEEDED" or run["summary"].get("selection_hash")!=row["selection_hash"]
                or canonical_hash(run['request'])!=run['request_hash']):
            raise MiningConflict("factor revision has no complete immutable mining result")
        if definition['engine_id']=='factor_combination_v1':
            configured=[(r['factor_id'],r['revision']) for r in run['request']['combination']['factors']]
            if configured!=[(r['factor_id'],r['revision']) for r in definition['components']]:
                raise MiningConflict('Combination definition changed its requested component revisions')
        report=await self.artifacts.get(str(row["report_artifact_id"]),run_id=run["run_id"],request_hash=run["request_hash"],
            role="report."+str(metrics["trial_sequence"]),expected_hash=row["report_hash"])
        if (report!=decoded(row["report_metrics"]) or not report["passed"] or report["validator_version"]!=VALIDATOR_VERSION
                or report["snapshot_hash"]!=snapshot["snapshot_hash"] or report["mapping"]!=decoded(row["mapping_json"])
                or report["trial_count"]!=row["trial_count"] or report["trial_count"]!=run["trial_count"]
                or report["protocol"]!=run["request"]["validation"] or report["protocol"]["evaluation_scope"]!="FORMAL_RESEARCH"):
            raise MiningConflict("factor report differs from its registered evidence or frozen protocol")
        searched=await self._search_for_run(run)
        selected=next((item for item in searched["selected"] if item["sequence"]==metrics["trial_sequence"]),None)
        if (selected is None or selected["definition"]!=definition or searched["selection_hash"]!=row["selection_hash"]
                or canonical_hash(searched["selected"])!=row["selection_hash"]
                or canonical_hash(selected["selection"])!=report["frozen_selection_hash"]):
            raise MiningConflict("independent report no longer matches its frozen selection evidence")
        values=await self.artifacts.get(metrics["values_artifact_id"],run_id=run["run_id"],request_hash=run["request_hash"],
            role="values."+str(metrics["trial_sequence"]))
        if values["definition"]!=definition or values["snapshot_hash"]!=snapshot["snapshot_hash"]:
            raise MiningConflict("factor value evidence does not match the frozen formula/input")
        return {"factor_id":str(row["factor_id"]),"revision":row["revision"],"formula_hash":row["formula_hash"],
            "engine_id":row["engine_id"],"evaluator_version":row["evaluator_version"],"feature_hash":row["feature_hash"],
            "operator_hash":row["operator_hash"],"validation_report_id":str(row["validation_id"]),"report_hash":row["report_hash"],
            "snapshot_hash":snapshot["snapshot_hash"],"selection_hash":row["selection_hash"],"run_id":run["run_id"]}

    async def _verify_publication(self,row):
        proof=await self._verify(row)
        run=await self.repository.get(proof['run_id'])
        if run['summary'].get('runtime_policy')!=RUNTIME_POLICY:
            raise MiningConflict('new publication requires verified durable trial admission and owned processes')
        return proof

    async def publish(self,request,key):
        pool=await self.repository.pool()
        identity=canonical_hash(request.model_dump(mode="json"))
        prior=await self._receipt(key,identity)
        if prior:
            return prior
        row=await self._revision(str(request.factor_id),request.revision,str(request.validation_report_id))
        proof=await self._verify_publication(row)
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))","f1-publication-key:"+key)
                prior=await self._receipt(key,identity,connection)
                if prior:
                    return prior
                current=await connection.fetchrow("select state,validation_state from factor.factor_revisions where factor_id=$1::uuid and revision=$2 for update",str(request.factor_id),request.revision)
                if current["state"] not in {"VALIDATED","PUBLISHED"} or current["validation_state"]!="PASSED":
                    raise MiningConflict("factor revision changed before publication")
                existing=await connection.fetchrow("select publication_id,validation_id,state from factor.factor_publications where factor_id=$1::uuid and factor_revision=$2 and channel='RESEARCH'",str(request.factor_id),request.revision)
                if existing and (str(existing["validation_id"])!=str(request.validation_report_id) or existing["state"]!="PUBLISHED"):
                    raise MiningConflict("research publication is already bound to another report or has been revoked")
                publication_id=str(existing["publication_id"]) if existing else new_uuid7()
                await connection.execute("""insert into factor.factor_publications(publication_id,factor_id,factor_revision,
                    channel,state,approved_at,validation_id) values ($1::uuid,$2::uuid,$3,'RESEARCH','PUBLISHED',now(),$4::uuid)
                    on conflict (factor_id,factor_revision,channel) do nothing""",publication_id,str(request.factor_id),request.revision,str(request.validation_report_id))
                await connection.execute("update factor.factor_revisions set state='PUBLISHED',published_at=coalesce(published_at,now()) where factor_id=$1::uuid and revision=$2",str(request.factor_id),request.revision)
                await connection.execute("""insert into core.idempotency_keys(tenant_id,scope,idempotency_key,request_hash,
                    resource_type,resource_id,expires_at) values ($1::uuid,'factor.publish.f1', $2,$3,'factor_publication',$4,now()+interval '365 days')""",
                    LOCAL_TENANT_ID,key,identity,publication_id)
                await PostgresOutboxRepository(self.repository._database_url).append(EventEnvelope.create("factor.revision.published.v1",
                    {**proof,"publication_id":publication_id,"channel":"RESEARCH"},dedup_key=publication_id,tenant_id=LOCAL_TENANT_ID),
                    aggregate_type="factor_revision",aggregate_id=str(request.factor_id),connection=connection)
        return await self._receipt(key,identity)

    async def _receipt(self,key,identity,connection=None):
        executor=connection if connection is not None else await self.repository.pool()
        row=await executor.fetchrow("""select id.request_hash,pub.publication_id,pub.factor_id,pub.factor_revision,pub.validation_id,
            pub.channel,pub.state from core.idempotency_keys id join factor.factor_publications pub on pub.publication_id::text=id.resource_id
            join factor.factor_definitions fd on fd.factor_id=pub.factor_id
            where id.tenant_id=$1::uuid and fd.tenant_id=$1::uuid and id.scope='factor.publish.f1' and id.idempotency_key=$2""",LOCAL_TENANT_ID,key)
        if row is None:
            return None
        if row["request_hash"]!=identity:
            raise MiningConflict("Idempotency-Key was already used for a different factor publication")
        return {key:value for key,value in self._json(row).items() if key!="request_hash"}

    async def load_reference(self,factor_id,revision):
        row=await self._revision(factor_id,revision)
        if (row["state"]!="PUBLISHED" or row["publication_state"]!="PUBLISHED"
                or row["published_report_id"]!=row["validation_id"]):
            raise MiningConflict("factor reference must use an explicitly published research revision")
        return row,await self._verify(row)

    async def revoke(self,factor_id,revision,*,reason,key):
        identity=canonical_hash({"factor_id":factor_id,"revision":revision,"reason":reason,"channel":"RESEARCH"})
        pool=await self.repository.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))","f1-revoke-key:"+key)
                prior=await connection.fetchrow("""select request_hash,resource_id from core.idempotency_keys
                    where tenant_id=$1::uuid and scope='factor.revoke.f1' and idempotency_key=$2""",LOCAL_TENANT_ID,key)
                if prior:
                    if prior["request_hash"]!=identity:
                        raise MiningConflict("Idempotency-Key was already used for another factor revocation")
                    return {"factor_id":factor_id,"revision":revision,"state":"REVOKED","channel":"RESEARCH"}
                row=await connection.fetchrow("""select fr.state from factor.factor_revisions fr join factor.factor_definitions fd using(factor_id)
                    where fr.factor_id=$1::uuid and fr.revision=$2 and fd.tenant_id=$3::uuid and fd.engine_id in ('template_search_v1','alpha_master_rl_qualified_v1','factor_combination_v1')
                    for update of fr""",factor_id,revision,LOCAL_TENANT_ID)
                if row is None:
                    raise MiningConflict("F1 factor revision was not found")
                used=await connection.fetchval("""select exists(select 1 from strategy.user_strategy_factor_references
                    where factor_id=$1::uuid and factor_revision=$2) or exists(select 1 from strategy.strategy_revisions
                    where factor_id=$1::uuid and factor_revision=$2)""",factor_id,revision)
                if used:
                    raise MiningConflict("factor revision is referenced by a strategy; retain it and publish a new revision instead")
                await connection.execute("update factor.factor_revisions set state='REVOKED',revoked_at=coalesce(revoked_at,now()) where factor_id=$1::uuid and revision=$2",factor_id,revision)
                await connection.execute("update factor.factor_publications set state='REVOKED',reason=$3 where factor_id=$1::uuid and factor_revision=$2 and channel='RESEARCH'",factor_id,revision,reason)
                await connection.execute("""insert into core.idempotency_keys(tenant_id,scope,idempotency_key,request_hash,
                    resource_type,resource_id,expires_at) values ($1::uuid,'factor.revoke.f1',$2,$3,'factor_revision',$4,now()+interval '365 days')""",
                    LOCAL_TENANT_ID,key,identity,factor_id+":"+str(revision))
                await PostgresOutboxRepository(self.repository._database_url).append(EventEnvelope.create("factor.revision.revoked.v1",
                    {"factor_id":factor_id,"revision":revision,"channel":"RESEARCH","reason":reason},dedup_key=factor_id+":"+str(revision),tenant_id=LOCAL_TENANT_ID),
                    aggregate_type="factor_revision",aggregate_id=factor_id,connection=connection)
        return {"factor_id":factor_id,"revision":revision,"state":"REVOKED","channel":"RESEARCH"}

    async def evaluate(self,factor_id,revision,*,snapshot_id,as_of=None):
        row,proof=await self.load_reference(factor_id,revision)
        snapshot,bars=await self.snapshots.read_rows(snapshot_id,DataUse.FACTOR)
        original=await self.snapshots.get(str(row["dataset_snapshot_id"]))
        if snapshot["members"][0]["instrument_id"]!=original["members"][0]["instrument_id"] or any(
                member["timeframe"]!="1d" for member in snapshot["members"]) or len(snapshot["members"])!=1:
            raise MiningConflict("factor evaluation snapshot must match its frozen single daily instrument")
        if snapshot["provenance"]["data_use"]["data_profile_id"]!=original["provenance"]["data_use"]["data_profile_id"]:
            raise MiningConflict("factor evaluation source/profile is incompatible with the frozen research input")
        if any(snapshot["provenance"].get(key)!=original["provenance"].get(key)
               for key in ("adjustment","price_currency","price_basis","volume_unit")):
            raise MiningConflict("factor evaluation adjustment, price basis and units must match the frozen input")
        if as_of is not None:
            if as_of.tzinfo is None:
                raise ValueError("factor decision time must include timezone")
            bars=tuple(bar for bar in bars if datetime.fromisoformat(bar["close_time"])<=as_of)
        if not bars:
            raise ValueError("factor decision time has no closed bar")
        if len(bars)>10000 or any(not bar["is_closed"] or bar["quality_status"]!="AVAILABLE" for bar in bars):
            raise MiningConflict("factor research replay requires at most 10000 AVAILABLE closed bars")
        values=await asyncio.to_thread(evaluate_formula,decoded(row["execution_definition"]),bars)
        return {"schema_version":"factor.research-values.v1","reference":proof,"snapshot_id":snapshot_id,
            "snapshot_hash":snapshot["snapshot_hash"],"values":list(values.values),"valid_mask":list(values.valid_mask),
            "warmup":values.warmup,"numeric_reasons":values.reasons,"open_times":[bar["open_time"] for bar in bars],
            "mapping":decoded(row["mapping_json"]),"channel":"RESEARCH"}

    async def trial_detail(self,run_id,sequence,*,include_series=False):
        run=await self.repository.get(run_id)
        if run is None:
            raise MiningConflict("factor mining run was not found")
        searched=await self._search_for_run(run)
        candidate=next((item for item in searched["attempts"] if item["sequence"]==sequence),None)
        if candidate is None:
            raise MiningConflict("trial is not part of this completed search attempt")
        return {key:value for key,value in candidate.items() if include_series or key not in {"values","valid_mask"}}

    async def _search_for_run(self,run):
        reference=run["summary"].get("search_artifact_id")
        digest=run["summary"].get("search_artifact_sha256")
        if reference is None:
            # Earlier pipeline commits retain the same proof in the final manifest.
            pool=await self.repository.pool()
            final_id=await pool.fetchval("select result_artifact_id from factor.mining_runs where run_id=$1::uuid and tenant_id=$2::uuid",run["run_id"],LOCAL_TENANT_ID)
            if final_id is None:
                raise MiningConflict("search detail is not yet available; use durable trial progress")
            manifest=await self.artifacts.get(str(final_id),run_id=run["run_id"],request_hash=run["request_hash"],role="result")
            reference,digest=manifest["search"]["artifact_id"],manifest["search"]["sha256"]
        return await self.artifacts.get(reference,run_id=run["run_id"],request_hash=run["request_hash"],role="search",expected_hash=digest)

    async def legacy_history(self,offset=0,limit=20):
        pool=await self.repository.pool()
        runs=await pool.fetch("""select factor_run_id as run_id,engine_id,state,dataset_snapshot_id,created_at
            from factor.factor_runs where tenant_id=$1::uuid and engine_id not in ('template_search_v1','alpha_master_rl_qualified_v1','factor_combination_v1')
            order by created_at desc,factor_run_id offset $2 limit $3""",LOCAL_TENANT_ID,offset,limit)
        factors=await pool.fetch("""select fd.factor_id,fd.formula_text,fd.engine_id,fd.created_from_run_id,fr.revision,
            fr.state,fr.validation_state,fr.validation_origin,fr.dataset_snapshot_id
            from factor.factor_definitions fd join factor.factor_revisions fr using(factor_id)
            where fd.tenant_id=$1::uuid and fr.validation_origin='LEGACY'
            order by fr.created_at desc,fd.factor_id,fr.revision desc offset $2 limit $3""",LOCAL_TENANT_ID,offset,limit)
        total_runs=await pool.fetchval("select count(*) from factor.factor_runs where tenant_id=$1::uuid and engine_id not in ('template_search_v1','alpha_master_rl_qualified_v1','factor_combination_v1')",LOCAL_TENANT_ID)
        total_factors=await pool.fetchval("""select count(*) from factor.factor_definitions fd join factor.factor_revisions fr using(factor_id)
            where fd.tenant_id=$1::uuid and fr.validation_origin='LEGACY'""",LOCAL_TENANT_ID)
        return {"runs":[self._json(row) for row in runs],"factors":[{**self._json(row),"can_publish_formal":False} for row in factors],
                "total_runs":total_runs,"total_factors":total_factors,"offset":offset,"limit":limit,"validation_origin":"LEGACY"}

    @staticmethod
    def _json(row):
        from datetime import datetime
        from uuid import UUID
        return {key:str(value) if isinstance(value,UUID) else value.isoformat() if isinstance(value,datetime)
                else decoded(value) if isinstance(value,str) and key in {"execution_definition","mapping_json","revision_metrics","report_metrics"} else value
                for key,value in dict(row).items()}
