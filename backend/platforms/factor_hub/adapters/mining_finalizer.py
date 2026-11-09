"""Commit F1 factor identities, revisions, evidence and terminal state together."""
import json

from platforms.factor_hub.domain.evaluation import VALIDATOR_VERSION
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.factor_hub.domain.registry import formula_identity,formula_text,registry_manifest
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID,PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7


class MiningFinalizer:
    def __init__(self,repository,artifacts):
        self.repository=repository
        self.artifacts=artifacts

    async def finalize(self,run_id,token,*,request,prepared,searched,validated,result_artifact,evidence):
        """Object writes precede this short database transaction; failures roll back all rows."""
        if validated["selection_hash"]!=searched["selection_hash"]:
            raise ValueError("validator result changed the candidate freeze")
        sequences={item["sequence"] for item in validated["reports"]}
        if validated["state"]=="SUCCEEDED" and sequences!={item["sequence"] for item in searched["selected"]}:
            raise ValueError("final result is missing a frozen candidate report")
        for item in validated["reports"]:
            sequence=str(item["sequence"])
            proof=evidence[sequence]
            report=await self.artifacts.get(proof["report_artifact_id"],run_id=run_id,request_hash=request.request_hash(),
                role="report."+sequence,expected_hash=proof["report_sha256"])
            values=await self.artifacts.get(proof["values_artifact_id"],run_id=run_id,request_hash=request.request_hash(),
                role="values."+sequence,expected_hash=proof["values_sha256"])
            if report!=item["report"] or values!={"definition":item["definition"],"values":item["values"],"snapshot_hash":prepared["snapshot"]["snapshot_hash"]}:
                raise ValueError("registered output objects differ from independent validation")
        async with self.repository.owned(run_id,token) as (connection,row):
            current=json.loads(row['request_json']) if isinstance(row['request_json'],str) else row['request_json']
            if request.request_hash()!=row['request_hash'] or canonical_hash(current)!=row['request_hash']:
                raise ValueError('mining request changed before final registration')
            if row["stage"]!="FINALIZING":
                raise ValueError("factor registration requires the finalizing checkpoint")
            if searched["selection_hash"]!=canonical_hash(searched["selected"]):
                raise ValueError("factor selection proof is inconsistent")
            snapshot=prepared["snapshot"]
            if str(row["dataset_snapshot_id"])!=snapshot["snapshot_id"]:
                raise ValueError("finalized factor input differs from the owned run")
            if sequences:
                accessed=await connection.fetchval("""select exists(select 1 from factor.holdout_accesses
                    where run_id=$1::uuid and selection_hash=$2 and state='READ' and not prior_seen)""",run_id,searched["selection_hash"])
                if not accessed:
                    raise ValueError("independent output has no persisted unexposed holdout read")
            profile_id=await self._profile(connection,request)
            await connection.execute("""insert into factor.factor_runs(factor_run_id,tenant_id,idempotency_key,
                dataset_snapshot_id,search_profile_id,search_profile_revision,engine_id,state,started_at,finished_at)
                values ($1::uuid,$2::uuid,$3,$4::uuid,$5::uuid,1,$6,'SUCCEEDED',$7,now())""",
                run_id,LOCAL_TENANT_ID,"f1:"+row["idempotency_key"],snapshot["snapshot_id"],profile_id,request.engine_id,row["compute_started_at"])
            registered=[]
            if validated["state"]=="REJECTED":
                await connection.execute("""update factor.mining_trials set status='REJECTED_HOLDOUT',
                    summary_json=summary_json||$2::jsonb where run_id=$1::uuid and status='SELECTED'""",run_id,
                    json.dumps({"reason":validated.get("reason","INDEPENDENT_VALIDATION_REJECTED")}))
            for item in sorted(validated["reports"],key=lambda value:value["formula_hash"]):
                definition=item["definition"]
                identity=formula_identity(definition)
                if identity!=item["formula_hash"]:
                    raise ValueError("validated formula identity differs from its registered evaluator")
                report=item["report"]
                selected=next(candidate for candidate in searched["selected"] if candidate["sequence"]==item["sequence"])
                if (selected["formula_hash"]!=identity or report["frozen_selection_hash"]!=canonical_hash(selected["selection"])
                        or report["snapshot_hash"]!=snapshot["snapshot_hash"] or report["trial_count"]!=row["trial_count"]
                        or report["validator_version"]!=VALIDATOR_VERSION):
                    raise ValueError("independent report does not match its frozen candidate, input and trial ledger")
                await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))","factor-identity:"+LOCAL_TENANT_ID+identity)
                factor_id=await connection.fetchval("select factor_id from factor.factor_definitions where tenant_id=$1::uuid and formula_hash=$2",LOCAL_TENANT_ID,identity)
                if factor_id is None:
                    factor_id=new_uuid7()
                    await connection.execute("""insert into factor.factor_definitions(factor_id,tenant_id,canonical_name,
                        formula_hash,formula_tokens,formula_text,family,created_from_run_id,engine_id,evaluator_version,feature_hash,operator_hash)
                        values ($1::uuid,$2::uuid,$3,$4,$5::jsonb,$3,$6,$7::uuid,$8,$9,$10,$11)""",
                        factor_id,LOCAL_TENANT_ID,formula_text(definition),identity,json.dumps(definition),definition["kind"],run_id,
                        definition["engine_id"],definition["evaluator_version"],definition["feature_hash"],definition["operator_hash"])
                factor_id=str(factor_id)
                revision=await connection.fetchval("select coalesce(max(revision),0)+1 from factor.factor_revisions where factor_id=$1::uuid",factor_id)
                proof=evidence[str(item["sequence"])]
                metrics={"run_id":run_id,"trial_sequence":item["sequence"],"evaluation_scope":request.validation.evaluation_scope,
                    "values_artifact_id":proof["values_artifact_id"],"selection_hash":searched["selection_hash"],"report":report}
                await connection.execute("""insert into factor.factor_revisions(factor_id,revision,dataset_snapshot_id,
                    search_profile_id,search_profile_revision,state,formula_tokens,metrics,validation_state,
                    execution_definition,mapping_json,validation_origin)
                    values ($1::uuid,$2,$3::uuid,$4::uuid,1,$5,$6::jsonb,$7::jsonb,$8,$6::jsonb,$9::jsonb,'F1_INDEPENDENT')""",
                    factor_id,revision,snapshot["snapshot_id"],profile_id,"VALIDATED" if report["passed"] else "DRAFT",json.dumps(definition),
                    json.dumps(metrics),"PASSED" if report["passed"] else "FAILED",json.dumps(report["mapping"]))
                validation_id=new_uuid7()
                await connection.execute("""insert into factor.factor_validation_reports(validation_id,factor_id,factor_revision,
                    dataset_snapshot_id,validator_engine,metrics,passed,report_artifact_id,report_hash,
                    protocol_version,report_scope,selection_hash,trial_count)
                    values ($1::uuid,$2::uuid,$3,$4::uuid,$5,$6::jsonb,$7,$8::uuid,$9,$10,$11,$12,$13)""",
                    validation_id,factor_id,revision,snapshot["snapshot_id"],VALIDATOR_VERSION,json.dumps(report),report["passed"],
                    proof["report_artifact_id"],proof["report_sha256"],request.validation.version,
                    request.validation.evaluation_scope,searched["selection_hash"],row["trial_count"])
                await connection.execute("""update factor.mining_trials set factor_id=$3::uuid,factor_revision=$4,validation_id=$5::uuid,
                    values_artifact_id=$6::uuid,selection_artifact_id=$7::uuid,status=$8
                    where run_id=$1::uuid and sequence=$2 and formula_hash=$9""",run_id,item["sequence"],factor_id,revision,validation_id,
                    proof["values_artifact_id"],proof["selection_artifact_id"],"VALIDATED" if report["passed"] else "REJECTED_HOLDOUT",identity)
                registered.append({"factor_id":factor_id,"revision":revision,"validation_report_id":validation_id,"passed":report["passed"]})
            # Use a transport-neutral event in the same transaction as all business rows.
            await PostgresOutboxRepository(self.repository._database_url).append(EventEnvelope.create("factor.mining.completed.v1",
                {"run_id":run_id,"snapshot_id":snapshot["snapshot_id"],"registered":registered},dedup_key=run_id,tenant_id=LOCAL_TENANT_ID),
                aggregate_type="factor_mining_run",aggregate_id=run_id,connection=connection)
            await self.repository.finish(connection,row,"SUCCEEDED",result_artifact_id=result_artifact.artifact_id,
                summary={"registered":registered,"candidate_count":len(searched["attempts"]),
                         "validated_count":sum(item["passed"] for item in registered),"selection_hash":searched["selection_hash"]})

    @staticmethod
    async def _profile(connection,request):
        registries=registry_manifest(request.engine_id)
        feature_version=registries["feature_hash"]
        operator_version=registries["operator_hash"]
        await connection.execute("""insert into factor.feature_registry_versions(registry_id,version,features_json,source_ref,compatibility_hash)
            values ('f1.features',$1::text,$2::jsonb,'registered-OHLCV-v1',$1::text) on conflict do nothing""",feature_version,json.dumps(registries["feature_registry"]))
        await connection.execute("""insert into factor.operator_registry_versions(registry_id,version,operators_json,max_stack_depth,compatibility_hash)
            values ('f1.operators',$1::text,$2::jsonb,64,$1::text) on conflict do nothing""",operator_version,json.dumps(registries["operator_registry"]))
        profile=request.search_configuration().canonical()
        identity=canonical_hash({"configuration":profile,"registries":registries})
        await connection.execute("""insert into factor.search_profiles(search_profile_id,revision,tenant_id,engine_id,
            feature_registry_id,feature_registry_version,operator_registry_id,operator_registry_version,
            hyperparameters,cost_model,walk_forward_config,profile_hash)
            values ($1::uuid,1,$2::uuid,$3,'f1.features',$4,'f1.operators',$5,$6::jsonb,$7::jsonb,$8::jsonb,$9)
            on conflict (tenant_id,profile_hash) do nothing""",new_uuid7(),LOCAL_TENANT_ID,request.engine_id,feature_version,
            operator_version,json.dumps(profile),json.dumps(profile["execution"]),json.dumps(profile["split"]),identity)
        return str(await connection.fetchval("select search_profile_id from factor.search_profiles where tenant_id=$1::uuid and profile_hash=$2",LOCAL_TENANT_ID,identity))
