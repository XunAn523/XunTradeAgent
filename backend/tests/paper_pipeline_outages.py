"""Real dependency outages with guaranteed restoration of owned CI services."""
import asyncio
import json
import time

from tests.paper_pipeline_evidence import financial_state
from tests.pipeline_market_services import OwnedPostgresService


class PaperDependencyOutage:
    MODES={'kafka-outage','clickhouse-outage','postgres-outage'}

    def __init__(self,mode,*,connection,directory,services,api,cleanup,**_):
        if mode not in self.MODES:raise ValueError('Unknown dependency outage')
        if services is None:raise RuntimeError('Dependency faults require owned services')
        self.dependency=mode.removesuffix('-outage');self.connection=connection;self.directory=directory
        self.services=services;self.api=api;self.cleanup=cleanup;self.postgres=None;self.recovery=None
        self.restore_pending=False

    async def restore(self):
        if not self.restore_pending:return
        if self.postgres:await asyncio.to_thread(self.postgres.restore)
        else:await asyncio.to_thread(self.services.unpause,self.dependency)
        self.restore_pending=False

    async def before_bar(self,index):
        if index!=1:return
        self.before=await financial_state(self.connection)
        self.cleanup.push_async_callback(self.restore)
        self.started=time.monotonic()
        if self.dependency=='postgres':
            self.postgres=OwnedPostgresService()
            self.restore_pending=True
            await asyncio.to_thread(self.postgres.pause)
        else:
            self.restore_pending=True
            await asyncio.to_thread(self.services.pause,self.dependency)
        if self.postgres:
            self.recovery=asyncio.create_task(self.observe_and_restore())
            self.cleanup.push_async_callback(self.finish_recovery)

    async def not_ready(self):
        async with asyncio.timeout(15):
            while True:
                response=await self.api.get('/readyz')
                state=response.json()
                dependency=next(row for row in state['dependencies'] if row['dependency']==self.dependency)
                if response.status_code==503 and state['status']=='not_ready' and dependency['state']!='UP':return state
                await asyncio.sleep(.1)

    async def observe_and_restore(self):
        try:
            observation=await self.not_ready()
            while time.monotonic()-self.started<3:await asyncio.sleep(.1)
            if not self.postgres:assert await financial_state(self.connection)==self.before
            (self.directory/'fault-boundary-observation.json').write_text(json.dumps({
                'point':'DEPENDENCY_UNAVAILABLE','dependency':self.dependency,'status':observation['status'],
                'dependencies':observation['dependencies'],'paused_seconds':time.monotonic()-self.started,
                'financial_unchanged_while_down':True if not self.postgres else None},indent=2))
        finally:await self.restore()

    async def finish_recovery(self):
        if self.recovery:await self.recovery

    async def after_ingested(self,index):
        if index!=1:return
        if self.recovery:await self.recovery
        else:await self.observe_and_restore()

    async def after_bar(self,index):pass
