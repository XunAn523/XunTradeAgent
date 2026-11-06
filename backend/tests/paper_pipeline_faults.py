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
    MODES={'claim-before-send','ack-before-mark','stale-publisher','commit-before-ack',
        'projection-late','before-financial-commit','duplicate-dispatch'}

    def __init__(self,mode,*,connection,database,broker,directory,launcher,plan,bars,cleanup,facts):
        if mode not in self.MODES:raise ValueError('Unknown full-pipeline fault')
        self.mode=mode;self.connection=connection;self.database=database;self.broker=broker
        self.directory=directory;self.launcher=launcher;self.plan=plan;self.bars=bars;self.cleanup=cleanup
        self.facts=facts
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
        if self.mode=='duplicate-dispatch':
            if index==0:
                self.observer,_=await receiver(self.broker,'owned-duplicate-observer')
                self.cleanup.push_async_callback(self.observer.stop)
            return
        if self.mode=='before-financial-commit':
            if index==1:
                from tests.paper_pipeline_evidence import financial_state
                self.before_financial=await financial_state(self.connection)
                self.cleanup.push_async_callback(self.drop_trigger)
                await self.connection.execute('create table core.validation_fault_target(open_time text not null)')
                await self.connection.execute('insert into core.validation_fault_target values($1)',self.bars[index].open_time.isoformat())
                await self.connection.execute("""create function core.validation_sleep_before_effect() returns trigger language plpgsql as $$
                    begin
                        if NEW.result_json->'bar'->>'open_time'=(select open_time from core.validation_fault_target) then
                            perform pg_sleep(30);
                        end if;
                        return NEW;
                    end $$;
                    create trigger validation_sleep_before_effect before insert on core.consumer_market_effects
                        for each row execute function core.validation_sleep_before_effect()""")
            return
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
        if self.mode=='duplicate-dispatch':return
        if self.mode=='before-financial-commit':
            if index==1:
                from tests.paper_pipeline_evidence import financial_state
                pid=await self.sleeping_backend()
                assert await financial_state(self.connection)==self.before_financial,'Uncommitted financial effects became visible'
                await self.worker('paper-matching','stop')
                # Abort only the observed sleeping backend in this fresh test DB.
                # This makes server-side connection-loss detection deterministic.
                await self.connection.fetchval("select pg_terminate_backend(pid) from pg_stat_activity where pid=$1 and datname=current_database() and wait_event='PgSleep'",pid)
                await self.drop_trigger()
                assert await financial_state(self.connection)==self.before_financial,'Hard-exit transaction did not roll back'
                (self.directory/'fault-boundary-observation.json').write_text(json.dumps({
                    'point':'FINANCIAL_WRITES_BEFORE_EFFECT_COMMIT','visible_during_transaction':False,'rollback_equal':True},indent=2))
                await self.worker('paper-matching','start')
            return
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
        if self.mode=='projection-late':
            from platforms.shared.kernel.events import EventEnvelope
            from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
            from aiokafka import AIOKafkaProducer
            reference={'provider_id':self.bars[0].source.provider_id,'instrument_id':self.bars[0].instrument_id,
                'timeframe':self.bars[0].timeframe.value,'open_time':self.bars[0].open_time.isoformat(),'revision':self.bars[0].revision}
            event=EventEnvelope.create('market.bar.closed.v1',reference,tenant_id=LOCAL_TENANT_ID,
                causation_id=self.event,dedup_key='controlled-early-notification:'+self.event)
            producer=AIOKafkaProducer(bootstrap_servers=self.broker,acks='all')
            await producer.start()
            try:metadata=await producer.send_and_wait(event.event_type,json.dumps(event.to_dict()).encode())
            finally:await producer.stop()
            async with asyncio.timeout(10):
                while True:
                    state=await self.connection.fetchrow('select state,reason from core.consumer_deliveries where event_id=$1::uuid',event.event_id)
                    if state and state['state']=='WAITING_FOR_DATA':break
                    await asyncio.sleep(.05)
            assert state['reason']=='EXACT_FACT_NOT_READY'
            facts=await self.facts.read_closed_bars(**{key:value for key,value in reference.items() if key!='open_time'},
                start_at=self.bars[0].open_time,end_at=self.bars[0].open_time,limit=1)
            assert not facts.bars
            from aiokafka.structs import TopicPartition
            observer,_=await receiver(self.broker,os.environ['PAPER_MATCHING_GROUP_ID'])
            try:committed=await observer.committed(TopicPartition(event.event_type,metadata.partition))
            finally:await observer.stop()
            assert committed is None or committed<=metadata.offset
            assert await self.connection.fetchval('select count(*) from trading.orders')==0
            (self.directory/'fault-boundary-observation.json').write_text(json.dumps({
                'point':'CLOSED_NOTIFICATION_BEFORE_FACT_PROJECTION','state':state['state'],'reason':state['reason'],
                'offset':metadata.offset,'committed_offset':committed,'facts_visible':False},indent=2))
            await self.worker('outbox-publisher','start')
            return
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
        if self.mode=='duplicate-dispatch':
            if index==0:await self.duplicate_dispatch()
            return
        if self.mode in {'projection-late','before-financial-commit'}:return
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

    async def drop_trigger(self):
        async with asyncio.timeout(5):
            await self.connection.execute('drop trigger if exists validation_sleep_before_effect on core.consumer_market_effects')

    async def sleeping_backend(self):
        async with asyncio.timeout(10):
            while True:
                pid=await self.connection.fetchval("""select pid from pg_stat_activity where datname=current_database()
                    and pid<>pg_backend_pid() and wait_event='PgSleep' and query like '%insert into core.consumer_market_effects%'""")
                if pid:return pid
                await asyncio.sleep(.05)

    async def duplicate_dispatch(self):
        from aiokafka import AIOKafkaProducer
        from apps.trading_service.strategy_routing import build_paper_routing
        from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
        original=await asyncio.wait_for(self.observer.getone(),10)
        assert json.loads(original.value)['payload']['open_time']==self.bars[0].open_time.isoformat()
        producer=AIOKafkaProducer(bootstrap_servers=self.broker,acks='all')
        await producer.start()
        try:
            for _ in range(10):await producer.send_and_wait(original.topic,original.value,key=original.key,partition=original.partition)
        finally:await producer.stop()
        actual=await self.facts.read_closed_bars(provider_id=self.bars[0].source.provider_id,
            instrument_id=self.bars[0].instrument_id,timeframe=self.bars[0].timeframe.value,
            start_at=self.bars[0].open_time,end_at=self.bars[0].open_time,revision=self.bars[0].revision,limit=1)
        matcher=PostgresPaperMatchingService(self.database)
        runtime=build_paper_routing(self.facts,matcher.writer)
        self.cleanup.push_async_callback(matcher.close);self.cleanup.push_async_callback(runtime.close)
        prepared=await runtime.router.prepare(actual.bars[0])
        pool=await runtime.router.bindings.pool()
        async def dispatch():
            async with pool.acquire() as connection:
                async with connection.transaction():return await runtime.router.route(connection,prepared,actual.bars[0])
        results=await asyncio.gather(*(dispatch() for _ in range(10)))
        assert len({row['signal_id'] for row in results})==1
        async with asyncio.timeout(15):
            while await self.connection.fetchval("select count(*) from core.consumer_deliveries where reference_json->>'open_time'=$1 and state='SUCCEEDED'",
                    self.bars[0].open_time.isoformat())!=11:
                await asyncio.sleep(.05)
        assert await self.connection.fetchval('select count(*) from trading.orders')==1
        assert await self.connection.fetchval('select count(*) from strategy.paper_signal_runs')==1
        (self.directory/'fault-boundary-observation.json').write_text(json.dumps({
            'point':'DUPLICATE_EVENT_AND_CONCURRENT_SIGNAL_DISPATCH','deliveries':11,'concurrent_dispatches':10,
            'signals':1,'orders':1},indent=2))
