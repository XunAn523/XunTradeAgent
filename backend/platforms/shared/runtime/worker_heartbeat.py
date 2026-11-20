"""Independent, bounded process liveness evidence; business leases stay separate."""
import asyncio
from contextlib import suppress
import logging
import json

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7

COMPONENTS=frozenset({'outbox-publisher','paper-matching','consumer-replay','factor-mining','versioned-backtest',
    'market-collector','agent-analysis','analytics-projection','dispatch-recovery','quant-workflow','factor-proposal','pa-workflow'})


class WorkerHeartbeat:
    def __init__(self,database_url,component,*,scope_name='',worker_id=None,interval_seconds=5,capabilities=None):
        if component not in COMPONENTS or len(scope_name)>160 or not .02<=interval_seconds<=10:
            raise ValueError('Invalid worker heartbeat identity or interval')
        self.database_url,self.component,self.scope_name=database_url,component,scope_name
        self.worker_id=worker_id or component+'-'+new_uuid7()
        self.interval_seconds=interval_seconds
        self.state,self.error_class='STARTING',None
        self.capabilities=capabilities or {}
        if set(self.capabilities)-{'paper_strategy_routing','workflow_bundle_routing','data_range_delivery','data_range_windows','pa_order_lifecycle','pa_management'} or any(type(value) is not bool for value in self.capabilities.values()):
            raise ValueError('Unsupported worker capability declaration')
        self._pool,self._task=None,None

    def mark(self,state,error_class=None):
        if state not in {'STARTING','READY','DEGRADED','STOPPED'}:
            raise ValueError('Invalid worker state')
        self.state,self.error_class=state,error_class[:120] if error_class else None

    async def _touch(self):
        if self._pool is None:
            import asyncpg
            self._pool=await asyncpg.create_pool(self.database_url,min_size=1,max_size=1,timeout=2,command_timeout=2,
                server_settings={'statement_timeout':'2000','idle_in_transaction_session_timeout':'5000'})
        await self._pool.execute("""insert into core.worker_heartbeats(tenant_id,component,scope_name,worker_id,state,error_class,capabilities_json)
            values($1::uuid,$2,$3,$4,$5,$6,$7::jsonb) on conflict(tenant_id,component,scope_name,worker_id) do update
            set state=$5,error_class=$6,capabilities_json=$7::jsonb,heartbeat_at=clock_timestamp()""",LOCAL_TENANT_ID,self.component,self.scope_name,
            self.worker_id,self.state,self.error_class,json.dumps(self.capabilities))

    async def _safe_touch(self):
        try:
            async with asyncio.timeout(2.5):
                await self._touch()
        except Exception as error:
            logging.getLogger(__name__).warning('Worker heartbeat unavailable after %s',type(error).__name__)

    async def _loop(self):
        while True:
            await asyncio.sleep(self.interval_seconds)
            await self._safe_touch()

    async def __aenter__(self):
        await self._safe_touch()
        self._task=asyncio.create_task(self._loop())
        return self

    async def __aexit__(self,error_type,error,traceback):
        if self._task:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
        self.mark('STOPPED',error_type.__name__ if error_type else None)
        await self._safe_touch()
        if self._pool is not None:
            try:
                await asyncio.wait_for(self._pool.close(),timeout=3)
            except TimeoutError:
                self._pool.terminate()
