"""Durable queue, bounded attempts and ownership-fenced immutable reports."""
import asyncio
import json
import os
from uuid import uuid4

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7


TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "BUDGET_EXHAUSTED"}


class BacktestConflict(ValueError):
    pass


class BacktestRepository:
    def __init__(self, database_url, tenant_id=LOCAL_TENANT_ID):
        self.database_url, self.tenant_id = database_url, tenant_id
        self._pool = None
        self._guard = asyncio.Lock()
        self._series_store=None

    async def pool(self):
        if self._pool is None:
            async with self._guard:
                if self._pool is None:
                    import asyncpg
                    self._pool = await asyncpg.create_pool(self.database_url, min_size=1, max_size=3, command_timeout=5)
        return self._pool

    async def close(self):
        if self._series_store is not None:await self._series_store.close();self._series_store=None
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def create(self, request, key):
        pool = await self.pool()
        async with pool.acquire() as connection, connection.transaction():
            await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))", "backtest-key:"+self.tenant_id+key)
            row = await connection.fetchrow("""select run_id,request_hash from trading.versioned_backtest_runs
                where tenant_id=$1::uuid and idempotency_key=$2""", self.tenant_id, key)
            if row is not None:
                if row["request_hash"] != request.identity():
                    raise BacktestConflict("Idempotency-Key was used for a different backtest")
                run_id = str(row["run_id"])
            else:
                run_id = new_uuid7()
                await connection.execute("""insert into trading.versioned_backtest_runs
                    (run_id,tenant_id,idempotency_key,request_hash,request_json,state)
                    values ($1::uuid,$2::uuid,$3,$4,$5::jsonb,'QUEUED')""", run_id, self.tenant_id, key,
                    request.identity(), request.model_dump_json())
                if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
                    from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
                    await DispatchRepository.enqueue_in(connection,'backtest',run_id,run_id,{'request_hash':request.identity()})
        return await self.get(run_id)

    async def get(self, run_id, *, include_report=True):
        pool = await self.pool()
        unified=os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified'
        projection_column='series_projection_id' if unified else 'null::uuid as series_projection_id'
        row = await pool.fetchrow("""select run_id,state,request_json,request_hash,attempt_count,cancel_requested,
            error_reason,created_at,finished_at,result_hash,""" + ("result_json" if include_report else "null as result_json") + ','+projection_column+ """
            from trading.versioned_backtest_runs where tenant_id=$1::uuid and run_id=$2::uuid""", self.tenant_id, run_id)
        if row is None:
            return None
        value = dict(row)
        for field in ("request_json", "result_json"):
            if isinstance(value[field], str):
                value[field] = json.loads(value[field])
        projection=value.pop('series_projection_id')
        if projection is not None and include_report and value['result_json'] is not None:
            from platforms.shared.adapters.analytics import AnalyticsStore
            if self._series_store is None:self._series_store=AnalyticsStore(self.database_url)
            series=await self._series_store.read_series(str(projection))
            counts=await pool.fetchval("select series_counts from core.analytics_projections where projection_id=$1::uuid and state='READY'",projection)
            if counts is None:raise BacktestConflict('Backtest projection has not been verified')
            counts=json.loads(counts) if isinstance(counts,str) else counts
            for name in counts:
                if name in ('equity_curve','trades','observations','rejected','decisions'):
                    if len(series.get(name,[]))!=counts[name]:raise BacktestConflict('Backtest time-series count differs')
                    value['result_json'][name]=series.get(name,[])
        if value["result_json"] is not None and canonical_hash(value["result_json"]) != value["result_hash"]:
            raise BacktestConflict("stored backtest report checksum mismatch")
        value["run_id"] = str(value["run_id"])
        for field in ("created_at", "finished_at"):
            if value[field] is not None:
                value[field] = value[field].isoformat()
        value["request"] = value.pop("request_json")
        value["report"] = value.pop("result_json")
        return value

    async def list(self, offset=0, limit=20):
        pool = await self.pool()
        rows = await pool.fetch("""select run_id from trading.versioned_backtest_runs
            where tenant_id=$1::uuid order by created_at desc,run_id offset $2 limit $3""", self.tenant_id, offset, limit)
        total = await pool.fetchval("select count(*) from trading.versioned_backtest_runs where tenant_id=$1::uuid", self.tenant_id)
        return {"items":[await self.get(str(row["run_id"]),include_report=False) for row in rows],"offset":offset,"limit":limit,"total":total}

    async def cancel(self, run_id):
        pool = await self.pool()
        await pool.execute("""update trading.versioned_backtest_runs set cancel_requested=true,
            state=case when state='QUEUED' then 'CANCELLED' else state end,
            finished_at=case when state='QUEUED' then clock_timestamp() else finished_at end
            where run_id=$1::uuid and tenant_id=$2::uuid and state in ('QUEUED','RUNNING')""", run_id,self.tenant_id)
        return await self.get(run_id)

    async def attempts(self,run_id):
        pool = await self.pool()
        rows = await pool.fetch("""select a.attempt,a.state,a.reason,a.maximum_rss_bytes,a.elapsed_ms,a.started_at,a.finished_at
            from trading.versioned_backtest_attempts a join trading.versioned_backtest_runs r using(run_id)
            where r.tenant_id=$1::uuid and r.run_id=$2::uuid order by a.attempt""",self.tenant_id,run_id)
        return [{key:value.isoformat() if hasattr(value,"isoformat") else value for key,value in dict(row).items()} for row in rows]

    async def lease(self, worker_id,*,run_id=None):
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified' and run_id is None:
            raise ValueError('Unified backtest execution requires a Kafka target')
        pool = await self.pool()
        async with pool.acquire() as connection, connection.transaction():
            await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))", "backtest-concurrency:"+self.tenant_id)
            expired = await connection.fetch("""select run_id,lease_token,attempt_count,cancel_requested
                from trading.versioned_backtest_runs where tenant_id=$1::uuid and state='RUNNING'
                and lease_until<=clock_timestamp() for update""",self.tenant_id)
            for item in expired:
                state = "CANCELLED" if item["cancel_requested"] else "FAILED" if item["attempt_count"]>=3 else "QUEUED"
                await connection.execute("""update trading.versioned_backtest_attempts set state='INTERRUPTED',reason='LEASE_EXPIRED',
                    finished_at=clock_timestamp() where lease_token=$1::uuid and state='RUNNING'""",item["lease_token"])
                await connection.execute("""update trading.versioned_backtest_runs set state=$2,lease_token=null,lease_owner=null,lease_until=null,
                    error_reason='LEASE_EXPIRED',finished_at=case when $2='QUEUED' then null else clock_timestamp() end
                    where run_id=$1::uuid""",item["run_id"],state)
            busy = await connection.fetchval("select exists(select 1 from trading.versioned_backtest_runs where tenant_id=$1::uuid and state='RUNNING')",self.tenant_id)
            if busy:
                return None
            token = str(uuid4())
            row = await connection.fetchrow("""update trading.versioned_backtest_runs set state='RUNNING',attempt_count=attempt_count+1,
                lease_token=$2::uuid,lease_owner=$3,lease_until=clock_timestamp()+interval '10 seconds',error_reason=null
                where run_id=(select run_id from trading.versioned_backtest_runs where tenant_id=$1::uuid and state='QUEUED'
                    and ($4::uuid is null or run_id=$4::uuid) and not cancel_requested and attempt_count<3 order by created_at,run_id limit 1 for update skip locked)
                returning run_id,request_hash,request_json,attempt_count,lease_token""",self.tenant_id,token,worker_id,run_id)
            if row is not None:
                await connection.execute("""insert into trading.versioned_backtest_attempts(run_id,attempt,lease_token,worker_id,state)
                    values ($1,$2,$3::uuid,$4,'RUNNING')""",row["run_id"],row["attempt_count"],token,worker_id)
                return dict(row)

    async def heartbeat(self, run_id, token):
        pool = await self.pool()
        return await pool.fetchrow("""update trading.versioned_backtest_runs set lease_until=clock_timestamp()+interval '10 seconds'
            where run_id=$1::uuid and tenant_id=$2::uuid and lease_token=$3::uuid and state='RUNNING'
            and lease_until>clock_timestamp() returning cancel_requested""",run_id,self.tenant_id,token)

    async def finish(self, run_id, token, *, state, reason=None, report=None, usage=None):
        if state not in TERMINAL or (state == "SUCCEEDED") != (report is not None):
            raise ValueError("invalid backtest terminal result")
        raw = json.dumps(report,allow_nan=False) if report is not None else None
        if raw is not None and len(raw.encode())>32*1024**2:
            raise BacktestConflict("backtest report exceeds its byte budget")
        pool = await self.pool()
        async with pool.acquire() as connection, connection.transaction():
            row = await connection.fetchrow("""select cancel_requested from trading.versioned_backtest_runs
                where run_id=$1::uuid and tenant_id=$2::uuid and lease_token=$3::uuid and state='RUNNING'
                and lease_until>clock_timestamp() for update""",run_id,self.tenant_id,token)
            if row is None:
                return False
            if row["cancel_requested"]:
                state,reason,report,raw = "CANCELLED","CANCEL_REQUESTED",None,None
            await connection.execute("""update trading.versioned_backtest_runs set state=$2,error_reason=$3,
                result_json=$4::jsonb,result_hash=$5,finished_at=clock_timestamp(),lease_token=null,lease_owner=null,lease_until=null
                where run_id=$1::uuid""",run_id,state,reason,raw,canonical_hash(report) if report is not None else None)
            await connection.execute("""update trading.versioned_backtest_attempts set state=$2,reason=$3,finished_at=clock_timestamp(),
                maximum_rss_bytes=$4,elapsed_ms=$5 where lease_token=$1::uuid""",token,state,reason,
                (usage or {}).get("maximum_rss_bytes"),(usage or {}).get("elapsed_ms"))
            if state=='SUCCEEDED' and os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
                from platforms.shared.adapters.analytics import AnalyticsStore
                await AnalyticsStore.enqueue_ref(connection,'backtest',str(run_id),{'result_hash':canonical_hash(report)})
        return True
