"""Owned leases, stable requests and holdout access authority for F1 jobs."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import os
import re
from datetime import datetime

from platforms.factor_hub.domain.mining_contracts import MiningRequest, TERMINAL_STATES
from platforms.factor_hub.domain.registry import registry_manifest
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.errors import DataHubError
from platforms.shared.kernel.ids import new_uuid7


class MiningConflict(DataHubError):
    code = "FACTOR_MINING_CONFLICT"
    status_code = 409


class LeaseLost(RuntimeError):
    pass


class CancellationRequested(RuntimeError):
    pass


def decoded(value):
    return json.loads(value) if isinstance(value,str) else value


class PostgresMiningRepository:
    def __init__(self, database_url: str):
        self._database_url = database_url
        self._pool = None
        self._guard = asyncio.Lock()

    async def pool(self):
        if self._pool is None:
            async with self._guard:
                if self._pool is None:
                    import asyncpg
                    self._pool = await asyncpg.create_pool(self._database_url,min_size=1,max_size=5,timeout=5,command_timeout=5)
        return self._pool

    async def close(self):
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def reference_manifest_in(self,connection,instrument,wanted=None):
        references=await connection.fetch("""
            select distinct on (fr.factor_id) fr.factor_id,fr.revision,fr.execution_definition,fd.formula_hash
            from factor.factor_revisions fr join factor.factor_definitions fd using (factor_id)
            join factor.factor_publications pub on pub.factor_id=fr.factor_id and pub.factor_revision=fr.revision
            join factor.factor_validation_reports report on report.validation_id=pub.validation_id
            join market.dataset_snapshot_members member on member.snapshot_id=fr.dataset_snapshot_id
            where fd.tenant_id=$1::uuid and pub.state='PUBLISHED' and pub.channel='RESEARCH'
              and fr.state='PUBLISHED' and fr.validation_origin='F1_INDEPENDENT'
              and report.passed and report.report_scope='FORMAL_RESEARCH' and member.instrument_id=$2
              and member.timeframe='1d' and fr.execution_definition is not null
              and fd.engine_id in ('template_search_v1','alpha_master_rl_qualified_v1')
              and ($3::text[] is null or fd.factor_id::text||':'||fr.revision::text=any($3::text[]))
            order by fr.factor_id,fr.revision desc
        """,LOCAL_TENANT_ID,instrument,wanted)
        if wanted and len(references)!=len(wanted):
            raise MiningConflict('Combination requires every exact, published, formally validated same-instrument factor revision')
        if len(references)>5000:raise MiningConflict('reference library exceeds the supported frozen baseline size')
        return [{'factor_id':str(row['factor_id']),'revision':row['revision'],
            'definition':decoded(row['execution_definition']),'formula_hash':row['formula_hash']} for row in references]

    async def create(self, request: MiningRequest, key: str, *, expected_references=None) -> dict:
        if request.engine_id=='alpha_master_rl_qualified_v1':
            from platforms.factor_hub.adapters.qualified_alpha_runtime import configured_runtime
            try:configured_runtime()
            except (RuntimeError,OSError) as exc:raise MiningConflict('Qualified AlphaMaster runtime is not configured or has changed') from exc
        pool = await self.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))", "mining-create:"+key)
                previous = await connection.fetchrow("select * from factor.mining_runs where tenant_id=$1::uuid and idempotency_key=$2",LOCAL_TENANT_ID,key)
                if previous:
                    if previous["request_hash"] != request.request_hash():
                        raise MiningConflict("Idempotency-Key was already used for a different factor mining request")
                    return self.public(previous)
                instrument = request.source.instrument_id if request.source else await connection.fetchval(
                    "select instrument_id from market.dataset_snapshot_members where snapshot_id=$1::uuid order by instrument_id limit 1",str(request.snapshot_id))
                registries=registry_manifest(request.engine_id)
                wanted=[str(r.factor_id)+':'+str(r.revision) for r in request.combination.factors] if request.combination else None
                manifest=await self.reference_manifest_in(connection,instrument,wanted)
                if expected_references is not None and manifest!=expected_references:
                    raise MiningConflict('Preregistered reference library changed before durable run creation')
                row = await connection.fetchrow("""insert into factor.mining_runs (
                    run_id,tenant_id,idempotency_key,request_hash,request_json,reference_manifest,registry_manifest)
                    values ($1::uuid,$2::uuid,$3,$4,$5::jsonb,$6::jsonb,$7::jsonb) returning *""",
                    new_uuid7(),LOCAL_TENANT_ID,key,request.request_hash(),json.dumps(request.canonical()),json.dumps(manifest),json.dumps(registries))
                await self.event(connection,str(row["run_id"]),None,"CREATED",{"request_hash":request.request_hash(),"reference_count":len(manifest)})
                if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
                    from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
                    await DispatchRepository.enqueue_in(connection,'mining',str(row['run_id']),str(row['run_id']),{'request_hash':request.request_hash()})
                return self.public(row)

    async def get(self, run_id: str) -> dict | None:
        pool = await self.pool()
        row = await pool.fetchrow("""select r.*,usage.maximum_rss_bytes,usage.elapsed_ms from factor.mining_runs r
            left join lateral (select coalesce(max(maximum_rss_bytes),0)::bigint maximum_rss_bytes,
                coalesce(sum(elapsed_ms),0)::bigint elapsed_ms from factor.mining_run_attempts where run_id=r.run_id) usage on true
            where r.run_id=$1::uuid and r.tenant_id=$2::uuid""",run_id,LOCAL_TENANT_ID)
        if row is None:
            return None
        return {**self.public(row),'resources':{key:row[key] for key in ('maximum_rss_bytes','elapsed_ms')}}

    async def existing(self,key: str,request_hash: str) -> dict | None:
        pool=await self.pool()
        row=await pool.fetchrow("select * from factor.mining_runs where tenant_id=$1::uuid and idempotency_key=$2",LOCAL_TENANT_ID,key)
        if row is not None and row["request_hash"]!=request_hash:
            raise MiningConflict("Idempotency-Key was already used for a different factor mining request")
        return self.public(row) if row else None

    async def list(self, *, offset=0, limit=20) -> dict:
        pool = await self.pool()
        rows = await pool.fetch("select * from factor.mining_runs where tenant_id=$1::uuid order by created_at desc,run_id desc offset $2 limit $3",LOCAL_TENANT_ID,offset,limit)
        total = await pool.fetchval("select count(*) from factor.mining_runs where tenant_id=$1::uuid",LOCAL_TENANT_ID)
        items=[]
        for row in rows:
            value=self.public(row)
            value["research_series_id"]=value.pop("request")["research_series_id"]
            items.append(value)
        return {"items":items,"offset":offset,"limit":limit,"total":total}

    async def cancel(self, run_id: str) -> dict | None:
        pool = await self.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                row=await connection.fetchrow("select * from factor.mining_runs where run_id=$1::uuid and tenant_id=$2::uuid for update",run_id,LOCAL_TENANT_ID)
                if row is None:
                    return None
                if row["state"] not in TERMINAL_STATES:
                    await connection.execute("""update factor.mining_runs set cancel_requested=true,
                        state=case when lease_until is null or lease_until<=now() then 'CANCELLED' else state end,
                        stage=case when lease_until is null or lease_until<=now() then 'COMPLETE' else stage end,
                        completed_at=case when lease_until is null or lease_until<=now() then now() else completed_at end,
                        updated_at=now() where run_id=$1::uuid""",run_id)
                    await self.event(connection,run_id,row["attempt_count"],"CANCEL_REQUESTED",{})
        return await self.get(run_id)

    async def lease(self, worker_id: str, *, lease_seconds=5, concurrency=1,run_id=None) -> dict | None:
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified' and run_id is None:
            raise ValueError('Unified mining execution requires a Kafka target')
        if not worker_id or len(worker_id)>120 or not 1<=lease_seconds<=60 or not 1<=concurrency<=16:
            raise ValueError("invalid worker identity, lease duration or concurrency")
        pool = await self.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))","mining-concurrency:"+LOCAL_TENANT_ID)
                await connection.execute("""update factor.mining_run_attempts a set state='LOST',completed_at=now()
                    from factor.mining_runs r where r.run_id=a.run_id and r.tenant_id=$1::uuid
                    and a.state='RUNNING' and r.lease_until<now()""",LOCAL_TENANT_ID)
                await connection.execute("""update factor.mining_trials t set status='INTERRUPTED',
                    summary_json=t.summary_json||'{"reason":"WORKER_LOST"}'::jsonb
                    from factor.mining_run_attempts a join factor.mining_runs r using(run_id)
                    where t.run_id=a.run_id and t.attempt=a.attempt and a.state='LOST'
                      and t.status='STARTED' and r.tenant_id=$1::uuid""",LOCAL_TENANT_ID)
                cancelled=await connection.fetch("""update factor.mining_runs set state='CANCELLED',stage='COMPLETE',
                    completed_at=now(),updated_at=now(),lease_token=null,lease_owner=null,lease_until=null
                    where tenant_id=$1::uuid and cancel_requested and state in ('RUNNING','VALIDATING')
                      and (lease_until is null or lease_until<=now()) returning run_id,attempt_count""",LOCAL_TENANT_ID)
                for cancelled_run in cancelled:
                    await connection.execute("update factor.mining_run_attempts set state='CANCELLED',completed_at=now() where run_id=$1::uuid and attempt=$2",cancelled_run["run_id"],cancelled_run["attempt_count"])
                    await self.event(connection,str(cancelled_run["run_id"]),cancelled_run["attempt_count"],"CANCELLED",{"reason":"CANCELLED_AFTER_LEASE_EXPIRY"})
                active=await connection.fetchval("select count(*) from factor.mining_runs where tenant_id=$1::uuid and lease_until>now() and state in ('RUNNING','VALIDATING')",LOCAL_TENANT_ID)
                if active>=concurrency:
                    return None
                row=await connection.fetchrow("""select * from factor.mining_runs
                    where tenant_id=$1::uuid and ($2::uuid is null or run_id=$2::uuid) and not cancel_requested and next_attempt_at<=now()
                      and state in ('PENDING','WAITING_FOR_DATA','RUNNING','VALIDATING')
                      and (lease_until is null or lease_until<=now())
                    order by created_at,run_id for update skip locked limit 1""",LOCAL_TENANT_ID,run_id)
                if row is None:
                    return None
                request=MiningRequest.model_validate(decoded(row["request_json"]))
                lost=await connection.fetchval("select count(*) from factor.mining_run_attempts where run_id=$1::uuid and state='LOST'",row["run_id"])
                if lost>=request.budget.worker_retry_limit:
                    await connection.execute("update factor.mining_runs set state='FAILED',stage='COMPLETE',error_json=$2::jsonb,completed_at=now(),lease_until=null,lease_token=null,lease_owner=null where run_id=$1::uuid",row["run_id"],json.dumps({"reason":"WORKER_RETRY_LIMIT"}))
                    await self.event(connection,str(row["run_id"]),row["attempt_count"],"FAILED",{"reason":"WORKER_RETRY_LIMIT"})
                    return None
                token=new_uuid7()
                grant=await connection.fetchrow("""update factor.mining_runs set
                    state=case when state='VALIDATING' then state else 'RUNNING' end,
                    attempt_count=attempt_count+1,lease_owner=$2,lease_token=$3::uuid,
                    lease_until=now()+make_interval(secs=>$4::integer),heartbeat_at=now(),updated_at=now()
                    where run_id=$1::uuid returning *""",row["run_id"],worker_id,token,max(1,lease_seconds))
                await connection.execute("""insert into factor.mining_run_attempts (run_id,attempt,lease_token,worker_id,state)
                    values ($1::uuid,$2,$3::uuid,$4,'RUNNING')""",row["run_id"],grant["attempt_count"],token,worker_id)
                await self.event(connection,str(row["run_id"]),grant["attempt_count"],"LEASED",{"resumed_stage":grant["stage"],"has_checkpoint":grant["checkpoint_artifact_id"] is not None})
                return {**dict(grant),"request_json":decoded(grant["request_json"]),"reference_manifest":decoded(grant["reference_manifest"]),"registry_manifest":decoded(grant["registry_manifest"])}

    async def heartbeat(self, run_id: str, token: str, *, lease_seconds=5) -> dict | None:
        if not 1<=lease_seconds<=60:
            raise ValueError("invalid lease duration")
        try:
            async with self.owned(run_id,token,allow_cancel=True) as (connection,row):
                await connection.execute("""update factor.mining_runs set lease_until=clock_timestamp()+make_interval(secs=>$3::integer),
                    heartbeat_at=clock_timestamp(),updated_at=clock_timestamp() where run_id=$1::uuid and lease_token=$2::uuid""",run_id,token,lease_seconds)
                await connection.execute("update factor.mining_run_attempts set heartbeat_at=clock_timestamp() where run_id=$1::uuid and attempt=$2 and lease_token=$3::uuid",run_id,row['attempt_count'],token)
                return {key:row[key] for key in ('attempt_count','cancel_requested','compute_started_at')}
        except LeaseLost:
            return None

    @asynccontextmanager
    async def owned(self, run_id: str, token: str, *, allow_cancel=False):
        pool=await self.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                row=await connection.fetchrow("""select * from factor.mining_runs where run_id=$1::uuid
                    and tenant_id=$3::uuid and lease_token=$2::uuid and lease_until>now()
                    and state in ('RUNNING','VALIDATING') for update""",run_id,token,LOCAL_TENANT_ID)
                if row is None:
                    raise LeaseLost("factor mining lease is no longer owned")
                # now() is fixed at transaction start, before a possible row
                # lock wait. Recheck with the authority clock after acquisition.
                checked_at=await connection.fetchval('select clock_timestamp()')
                if row['lease_until']<=checked_at:
                    raise LeaseLost('factor mining lease expired while waiting for ownership')
                if row["cancel_requested"] and not allow_cancel:
                    raise CancellationRequested("factor mining cancellation was requested")
                yield connection,{**dict(row),'authority_checked_at':checked_at}

    async def remaining_seconds(self,run_id,token,phase):
        if phase not in {'prepare','search','validate'}:
            raise ValueError('unknown budget phase')
        async with self.owned(run_id,token) as (_,row):
            request=MiningRequest.model_validate(decoded(row['request_json']))
            started=row['created_at'] if phase=='prepare' else row['compute_started_at']
            if started is None:
                raise MiningConflict('compute budget requires a durable start clock')
            elapsed=max(0,(row['authority_checked_at']-started).total_seconds())
            remaining=(request.budget.data_wait_seconds if phase=='prepare' else request.budget.max_seconds)-elapsed
            return min(30,remaining) if phase=='prepare' else remaining

    async def checkpoint(self, run_id: str, token: str, *, stage: str, artifact_id: str, artifact_hash: str,
                         snapshot_id: str | None=None, summary: dict | None=None):
        order={"PREPARING":0,"SEARCHING":1,"FREEZING":2,"VALIDATING":3,"FINALIZING":4}
        if stage not in order:
            raise ValueError("invalid mining checkpoint stage")
        if not re.fullmatch(r"[0-9a-f]{64}",artifact_hash):
            raise ValueError("invalid checkpoint hash")
        async with self.owned(run_id,token) as (connection,row):
            if order[stage]<order.get(row["stage"],0):
                raise MiningConflict("checkpoint stage cannot move backwards")
            if snapshot_id and row["dataset_snapshot_id"] and str(row["dataset_snapshot_id"])!=snapshot_id:
                raise MiningConflict("mining input snapshot cannot change after preparation")
            if stage=="VALIDATING" and row["stage"] not in {"FREEZING","VALIDATING"}:
                raise MiningConflict("independent validation requires a candidate freeze first")
            ready=await connection.fetchval("""select exists(select 1 from core.artifacts where artifact_id=$1::uuid
                and tenant_id=$2::uuid and state='READY' and sha256=$3 and metadata->>'run_id'=$4
                and metadata->>'request_hash'=$5)""",artifact_id,LOCAL_TENANT_ID,artifact_hash,run_id,row["request_hash"])
            if not ready:
                raise MiningConflict("checkpoint artifact is missing or does not match its run, request and hash")
            await connection.execute("""update factor.mining_runs set checkpoint_artifact_id=$3::uuid,checkpoint_hash=$4,
                stage=$5,state=case when $5='VALIDATING' then 'VALIDATING' else 'RUNNING' end,
                dataset_snapshot_id=coalesce($6::uuid,dataset_snapshot_id),summary_json=summary_json||$7::jsonb,
                compute_started_at=case when $5='SEARCHING' then coalesce(compute_started_at,now()) else compute_started_at end,
                updated_at=now() where run_id=$1::uuid and lease_token=$2::uuid""",
                run_id,token,artifact_id,artifact_hash,stage,snapshot_id,json.dumps(summary or {}))
            await self.event(connection,run_id,row["attempt_count"],"CHECKPOINT",{"stage":stage,"artifact_id":artifact_id,"sha256":artifact_hash})

    async def wait_for_data(self,run_id: str,token: str,*,reason="DATA_PENDING",retry_seconds=5):
        async with self.owned(run_id,token) as (connection,row):
            if row["stage"]!="PREPARING":
                raise MiningConflict("data waiting cannot reset an executing or frozen experiment")
            request=MiningRequest.model_validate(decoded(row["request_json"]))
            if (row['authority_checked_at']-row["created_at"]).total_seconds()>=request.budget.data_wait_seconds:
                await self.finish(connection,row,"FAILED",error={"reason":"DATA_WAIT_TIMEOUT"})
                return
            await connection.execute("""update factor.mining_runs set state='WAITING_FOR_DATA',
                lease_token=null,lease_owner=null,lease_until=null,next_attempt_at=now()+make_interval(secs=>$2::integer),
                error_json=$3::jsonb,updated_at=now() where run_id=$1::uuid""",run_id,max(1,min(retry_seconds,60)),json.dumps({"reason":reason}))
            await connection.execute("update factor.mining_run_attempts set state='WAITING_FOR_DATA',completed_at=now() where run_id=$1::uuid and attempt=$2",run_id,row["attempt_count"])
            await self.event(connection,run_id,row["attempt_count"],"WAITING_FOR_DATA",{"reason":reason})

    async def trial_progress(self,run_id: str,token: str,progress: dict):
        """A committed START admits calculation and consumes budget until completion or interruption."""
        if set(progress)!={"type","trial"} or progress["type"] not in {"START","DONE"}:
            raise ValueError("invalid mining trial progress record")
        trial=progress["trial"]
        sequence=trial.get("sequence")
        if type(sequence) is not int or sequence<1 or len(json.dumps(trial))>65536:
            raise ValueError("invalid mining trial sequence or summary size")
        async with self.owned(run_id,token) as (connection,row):
            if row["stage"]!="SEARCHING":
                raise MiningConflict("trial progress requires the owned searching stage")
            existing=await connection.fetchrow("select * from factor.mining_trials where run_id=$1::uuid and sequence=$2",run_id,sequence)
            if progress["type"]=="START":
                if existing:
                    if existing["attempt"]!=row["attempt_count"] or any(decoded(existing["summary_json"]).get(key)!=trial.get(key) for key in ("kind","parameters")):
                        raise MiningConflict("trial sequence is already bound to another attempt or formula")
                    return
                request=MiningRequest.model_validate(decoded(row["request_json"]))
                if sequence!=row["trial_count"]+1 or sequence>request.budget.max_attempts:
                    raise MiningConflict("trial sequence must consume the next remaining budget slot")
                await connection.execute("""insert into factor.mining_trials(run_id,sequence,attempt,status,summary_json)
                    values ($1::uuid,$2,$3,'STARTED',$4::jsonb)""",run_id,sequence,row["attempt_count"],json.dumps(trial))
                await connection.execute("update factor.mining_runs set trial_count=$2,updated_at=now() where run_id=$1::uuid",run_id,sequence)
            else:
                if existing is None or existing["attempt"]!=row["attempt_count"]:
                    raise MiningConflict("completed trial must belong to a durably started current attempt")
                if existing["status"]!="STARTED":
                    if decoded(existing["summary_json"])!=trial:
                        raise MiningConflict("completed trial progress cannot change its saved result")
                    return
                for key in ("kind","parameters"):
                    if decoded(existing["summary_json"]).get(key)!=trial.get(key):
                        raise MiningConflict("completed trial formula changed after it started")
                if trial.get("status") not in {"SELECTED","REJECTED_SELECTION","NUMERIC_DUPLICATE","INVALID","STRUCTURAL_DUPLICATE"}:
                    raise ValueError("invalid completed trial status")
                await connection.execute("""update factor.mining_trials set status=$3,formula_hash=$4,
                    execution_definition=$5::jsonb,summary_json=$6::jsonb where run_id=$1::uuid and sequence=$2""",
                    run_id,sequence,trial["status"],trial.get("formula_hash"),json.dumps(trial.get("definition")),json.dumps(trial))
            await self.event(connection,run_id,row["attempt_count"],"TRIAL_"+progress["type"],{"sequence":sequence})

    async def usage(self,run_id: str,token: str,*,maximum_rss_bytes: int,elapsed_ms: int):
        if (type(maximum_rss_bytes) is not int or type(elapsed_ms) is not int
                or not 0<=maximum_rss_bytes<2**63 or not 0<=elapsed_ms<2**63):
            raise ValueError("invalid compute resource measurements")
        async with self.owned(run_id,token,allow_cancel=True) as (connection,row):
            await connection.execute("""update factor.mining_run_attempts set maximum_rss_bytes=greatest(maximum_rss_bytes,$3),
                elapsed_ms=elapsed_ms+$4 where run_id=$1::uuid and attempt=$2""",run_id,row["attempt_count"],maximum_rss_bytes,elapsed_ms)

    async def restart(self,run_id: str,token: str,*,reason: str):
        async with self.owned(run_id,token) as (connection,row):
            accessed=await connection.fetchval("select exists(select 1 from factor.holdout_accesses where run_id=$1::uuid and state in ('GRANTED','READ'))",run_id)
            if accessed:
                raise MiningConflict("an experiment that accessed holdout cannot restart candidate selection")
            await connection.execute("""update factor.mining_runs set stage='PREPARING',state='RUNNING',
                checkpoint_artifact_id=null,checkpoint_hash=null,updated_at=now() where run_id=$1::uuid""",run_id)
            await self.event(connection,run_id,row["attempt_count"],"EXPLICIT_RESTART",{"reason":reason})

    async def terminal(self, run_id: str, token: str, state: str, *, error: dict | None=None,
                       summary: dict | None=None, result_artifact_id: str | None=None):
        if state not in TERMINAL_STATES:
            raise ValueError("invalid terminal state")
        async with self.owned(run_id,token,allow_cancel=state=="CANCELLED") as (connection,row):
            await self.finish(connection,row,state,error=error,summary=summary,result_artifact_id=result_artifact_id)

    async def finish(self, connection, row, state, *, error=None, summary=None,result_artifact_id=None):
        valid=await connection.fetchval("""select lease_until>clock_timestamp() and lease_token=$2::uuid
            from factor.mining_runs where run_id=$1::uuid""",row["run_id"],row["lease_token"])
        if not valid:
            raise LeaseLost("factor mining lease expired before final transaction commit")
        if state=="SUCCEEDED":
            if row["stage"]!="FINALIZING" or result_artifact_id is None:
                raise MiningConflict("successful mining requires finalized, registered output")
            ready=await connection.fetchval("""select exists(select 1 from core.artifacts where artifact_id=$1::uuid
                and tenant_id=$2::uuid and state='READY' and metadata->>'run_id'=$3
                and metadata->>'request_hash'=$4)""",result_artifact_id,LOCAL_TENANT_ID,str(row["run_id"]),row["request_hash"])
            if not ready:
                raise MiningConflict("successful mining output is missing or belongs to another request")
        await connection.execute("""update factor.mining_runs set state=$2,stage='COMPLETE',error_json=$3::jsonb,
            summary_json=summary_json||$4::jsonb,result_artifact_id=coalesce($5::uuid,result_artifact_id),
            completed_at=now(),updated_at=now(),lease_token=null,lease_owner=null,lease_until=null
            where run_id=$1::uuid""",row["run_id"],state,json.dumps(error) if error else None,json.dumps(summary or {}),result_artifact_id)
        await connection.execute("update factor.mining_run_attempts set state=$3,completed_at=now(),error_json=$4::jsonb where run_id=$1::uuid and attempt=$2",row["run_id"],row["attempt_count"],state,json.dumps(error) if error else None)
        await connection.execute("""update factor.mining_trials set status='INTERRUPTED',
            summary_json=summary_json||$3::jsonb where run_id=$1::uuid and attempt=$2 and status='STARTED'""",
            row["run_id"],row["attempt_count"],json.dumps({"reason":(error or {}).get("reason",state)}))
        await self.event(connection,str(row["run_id"]),row["attempt_count"],state,summary or error or {})
        if state=='SUCCEEDED' and os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            from platforms.shared.adapters.analytics import AnalyticsStore
            await AnalyticsStore.enqueue_ref(connection,'mining',str(row['run_id']),{'request_hash':row['request_hash']})

    async def holdout_access(self, run_id: str, token: str, *, selection_hash: str, instrument_id: str,
                             timeframe: str,start_at,end_at) -> dict:
        if not re.fullmatch(r"[0-9a-f]{64}",selection_hash):
            raise ValueError("invalid selection hash")
        if (not isinstance(start_at,datetime) or not isinstance(end_at,datetime)
                or start_at.tzinfo is None or end_at.tzinfo is None or start_at>=end_at):
            raise ValueError("holdout access requires an explicit timezone-aware interval")
        async with self.owned(run_id,token) as (connection,row):
            if row["stage"] not in {"FREEZING","VALIDATING"} or decoded(row["summary_json"]).get("selection_hash") != selection_hash:
                raise MiningConflict("holdout access requires the persisted immutable candidate freeze")
            scope=await connection.fetchval("""select exists(select 1 from market.dataset_snapshots ds
                join market.dataset_snapshot_members member on member.snapshot_id=ds.snapshot_id
                where ds.snapshot_id=$1::uuid and ds.state='READY' and member.instrument_id=$2
                  and member.timeframe=$3 and ds.start_at<=$4 and ds.end_at>=$5
                  and (ds.provenance->'data_use'->'allowed_uses') ? 'FACTOR')""",
                row["dataset_snapshot_id"],instrument_id,timeframe,start_at,end_at)
            if not scope:
                raise MiningConflict("holdout access is outside the registered READY snapshot scope")
            await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))","holdout:"+LOCAL_TENANT_ID+instrument_id+timeframe)
            previous=await connection.fetchrow("select * from factor.holdout_accesses where run_id=$1::uuid order by created_at limit 1",run_id)
            if previous:
                if previous["selection_hash"] != selection_hash:
                    raise MiningConflict("holdout access is already bound to another immutable candidate freeze")
                if (previous["instrument_id"]!=instrument_id or previous["timeframe"]!=timeframe
                        or previous["start_at"]!=start_at or previous["end_at"]!=end_at):
                    raise MiningConflict("holdout access scope changed after the immutable grant")
                return {"access_id":str(previous["access_id"]),"state":previous["state"],"prior_seen":previous["prior_seen"]}
            seen=await connection.fetchval("""select exists(select 1 from factor.holdout_accesses
                where tenant_id=$1::uuid and instrument_id=$2 and timeframe=$3 and state in ('GRANTED','READ')
                  and start_at<$5 and end_at>$4)""",LOCAL_TENANT_ID,instrument_id,timeframe,start_at,end_at)
            request=decoded(row["request_json"])
            access_id=new_uuid7()
            state="DENIED" if seen else "GRANTED"
            await connection.execute("""insert into factor.holdout_accesses (access_id,tenant_id,run_id,research_series_id,
                instrument_id,timeframe,start_at,end_at,selection_hash,state,prior_seen)
                values ($1::uuid,$2::uuid,$3::uuid,$4,$5,$6,$7,$8,$9,$10,$11)""",access_id,LOCAL_TENANT_ID,
                run_id,request["research_series_id"],instrument_id,timeframe,start_at,end_at,selection_hash,state,seen)
            await self.event(connection,run_id,row["attempt_count"],"HOLDOUT_ACCESS",{"access_id":access_id,"state":state,"prior_seen":seen})
            return {"access_id":access_id,"state":state,"prior_seen":seen}

    async def events(self, run_id: str, *, after=0, limit=100):
        pool=await self.pool()
        rows=await pool.fetch("""select e.event_sequence,e.event_type,e.payload,e.created_at from factor.mining_run_events e
            join factor.mining_runs r using(run_id) where run_id=$1::uuid and r.tenant_id=$2::uuid
            and event_sequence>$3 order by event_sequence limit $4""",run_id,LOCAL_TENANT_ID,after,limit)
        return [{"sequence":row["event_sequence"],"type":row["event_type"],"payload":decoded(row["payload"]),"at":row["created_at"].isoformat()} for row in rows]

    async def mark_holdout_read(self,run_id,token,access_id):
        async with self.owned(run_id,token) as (connection,row):
            if row["stage"]!="VALIDATING":
                raise MiningConflict("holdout reads require the owned independent validation stage")
            changed=await connection.fetchval("""update factor.holdout_accesses set state='READ' where access_id=$1::uuid
                and run_id=$2::uuid and state='GRANTED' returning access_id""",access_id,run_id)
            if changed:
                await self.event(connection,run_id,row["attempt_count"],"HOLDOUT_READ",{"access_id":access_id})

    async def trials(self,run_id,*,offset=0,limit=20):
        pool=await self.pool()
        rows=await pool.fetch("""select t.sequence,t.attempt,t.formula_hash,t.status,t.summary_json,t.factor_id,t.factor_revision,
            t.validation_id from factor.mining_trials t join factor.mining_runs r using(run_id)
            where t.run_id=$1::uuid and r.tenant_id=$2::uuid order by t.sequence offset $3 limit $4""",run_id,LOCAL_TENANT_ID,offset,limit)
        total=await pool.fetchval("""select count(*) from factor.mining_trials t join factor.mining_runs r using(run_id)
            where t.run_id=$1::uuid and r.tenant_id=$2::uuid""",run_id,LOCAL_TENANT_ID)
        return {"items":[{key:decoded(value) if key=="summary_json" else str(value) if key in {"factor_id","validation_id"} and value else value
                          for key,value in dict(row).items()} for row in rows],"total":total,"offset":offset,"limit":limit}

    @staticmethod
    async def event(connection,run_id,attempt,event_type,payload):
        await connection.execute("insert into factor.mining_run_events (run_id,attempt,event_type,payload) values ($1::uuid,$2,$3,$4::jsonb)",run_id,attempt,event_type,json.dumps(payload))

    @staticmethod
    def public(row) -> dict:
        return {"run_id":str(row["run_id"]),"contract_version":"factor-mining.v1","request_hash":row["request_hash"],
            "request":decoded(row["request_json"]),"state":row["state"],"stage":row["stage"],
            "cancel_requested":row["cancel_requested"],"attempt_count":row["attempt_count"],"trial_count":row["trial_count"],
            "snapshot_id":str(row["dataset_snapshot_id"]) if row["dataset_snapshot_id"] else None,
            "summary":decoded(row["summary_json"]),"error":decoded(row["error_json"]),
            "created_at":row["created_at"].isoformat(),"updated_at":row["updated_at"].isoformat(),
            "completed_at":row["completed_at"].isoformat() if row["completed_at"] else None}
