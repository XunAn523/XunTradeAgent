"""Real, owned process faults used by the full financial-oracle scenarios."""
import asyncio
import json
import os
import subprocess
import sys

from scripts.worker_runtime import settings_hash
from tests.browser_runtime import stop
from tests.flink_pipeline_support import BACKEND
from tests.integration.test_kafka_consumption import receiver
from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository


class PaperPipelineFault:
    MODES={'claim-before-send','ack-before-mark','stale-publisher','commit-before-ack'}

    def __init__(self,mode,*,connection,database,broker,directory,launcher,plan,bars,cleanup):
        if mode not in self.MODES:raise ValueError('Unknown full-pipeline fault')
        self.mode=mode;self.connection=connection;self.database=database;self.broker=broker
        self.directory=directory;self.launcher=launcher;self.plan=plan;self.bars=bars;self.cleanup=cleanup
        self.observer=None;self.old=None;self.event=None;self.marker=None
        self.repository=PostgresOutboxRepository(database)
        cleanup.push_async_callback(self.repository.close)

    async def worker(self,component,action):
        module=next(row['module'] for row in self.plan['workers'] if row['component']==component)
        if action=='stop':return await asyncio.to_thread(self.launcher.stop,component,module)
        return await asyncio.to_thread(self.launcher.start,component,module,settings_hash())

    async def expired(self):
        async with asyncio.timeout(5):
            while not await self.connection.fetchval('select lease_until<=clock_timestamp() from core.outbox_events where event_id=$1::uuid',self.event):
                await asyncio.sleep(.02)

    async def hard_exit(self,index):
        marker=self.directory/('fault-'+self.mode+'.json')
        environment={**os.environ,'XUNTRADE_TEST_FAULT_MODE':self.mode,
            'XUNTRADE_TEST_FAULT_MARKER':str(marker),'XUNTRADE_TEST_FAULT_BAR':self.bars[index].open_time.isoformat()}
        flags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0
        with (self.directory/('fault-'+self.mode+'.log')).open('wb') as output:
            process=subprocess.Popen([sys.executable,'-m','tests.pipeline_fault_worker'],cwd=BACKEND,env=environment,
                stdout=output,stderr=output,stdin=subprocess.DEVNULL,creationflags=flags,start_new_session=os.name!='nt')
            self.cleanup.push_async_callback(asyncio.to_thread,stop,process)
            assert await asyncio.to_thread(process.wait,20)==73,'Fault child did not reach its durable boundary'
        self.marker=json.loads(marker.read_text())
        return self.marker

    async def before_bar(self,index):
        if self.mode=='commit-before-ack':
            if index==1:await self.worker('paper-matching','stop')
            return
        if index!=0:return
        async with asyncio.timeout(10):
            while await self.connection.fetchval("select count(*) from core.outbox_events where event_type='market.raw.normalized.v1' and publish_status<>'PUBLISHED'"):
                await asyncio.sleep(.05)
        await self.worker('outbox-publisher','stop')
        self.observer,_=await receiver(self.broker,'owned-fault-raw-observer','market.raw.normalized.v1')
        self.cleanup.push_async_callback(self.observer.stop)

    async def after_ingested(self,index):
        if self.mode=='commit-before-ack':
            if index==1:
                await self.hard_exit(index)
                delivery=await self.connection.fetchrow('select * from core.consumer_deliveries where delivery_id=$1::uuid',self.marker['delivery_id'])
                assert delivery['state']=='SUCCEEDED'
                assert await self.connection.fetchval('select count(*) from trading.fills')==1
                from aiokafka.structs import TopicPartition
                observer,_=await receiver(self.broker,os.environ['PAPER_MATCHING_GROUP_ID'])
                try:
                    committed=await observer.committed(TopicPartition(self.marker['topic'],self.marker['partition']))
                    assert committed is not None and committed<=self.marker['offset'],'Fault occurred after Kafka acknowledgement'
                finally:await observer.stop()
                await self.worker('paper-matching','start')
            return
        if index!=0:return
        self.event=str(await self.connection.fetchval("select event_id from core.outbox_events where event_type='market.raw.normalized.v1' and payload->'bar'->>'open_time'=$1",self.bars[0].open_time.isoformat()))
        if self.mode=='stale-publisher':
            leased=await self.repository.lease_batch(worker_id='controlled-stale-publisher',lease_seconds=1)
            self.old=next(event for event in leased if event.event_id==self.event)
            self.marker={'point':'OLD_LEASE_RETAINED','event_id':self.event}
        else:
            await self.hard_exit(index)
            assert self.marker['event_id']==self.event
        assert await self.connection.fetchval('select publish_status from core.outbox_events where event_id=$1::uuid',self.event)=='LEASED'
        await self.expired()
        await self.worker('outbox-publisher','start')

    async def after_bar(self,index):
        if self.mode=='commit-before-ack' or index!=0:return
        async with asyncio.timeout(10):
            while await self.connection.fetchval('select publish_status from core.outbox_events where event_id=$1::uuid',self.event)!='PUBLISHED':
                await asyncio.sleep(.05)
        expected=2 if self.mode=='ack-before-mark' else 1
        received=[]
        async with asyncio.timeout(15):
            while len(received)<expected:
                for records in (await self.observer.getmany(timeout_ms=500)).values():
                    received.extend(row for row in records if json.loads(row.value)['event_id']==self.event)
        for records in (await self.observer.getmany(timeout_ms=500)).values():
            received.extend(row for row in records if json.loads(row.value)['event_id']==self.event)
        assert len(received)==expected
        assert len({row.value for row in received})==1
        assert len({(row.partition,row.offset) for row in received})==expected
        if self.mode=='ack-before-mark':
            assert (received[0].partition,received[0].offset)==(self.marker['partition'],self.marker['offset'])
        if self.old:
            assert not await self.repository.mark_published(self.old.event_id,self.old.lease_token)
            assert not await self.repository.mark_failed(self.old.event_id,self.old.lease_token)
            assert not await self.repository.renew_batch([self.old],lease_seconds=1)
        evidence={**self.marker,'raw_copies':expected,'same_wire_bytes':True,
            'lease_count':await self.connection.fetchval('select lease_count from core.outbox_events where event_id=$1::uuid',self.event),
            'stale_updates_rejected':self.old is not None}
        assert evidence['lease_count']==2
        (self.directory/'fault-boundary-observation.json').write_text(json.dumps(evidence,indent=2))
