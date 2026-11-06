"""Wrong-input isolation and explicit policy changes over the real pipeline."""
import asyncio
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
import hashlib
import json
from types import SimpleNamespace
from uuid import uuid4

from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from tests.integration.test_kafka_consumption import receiver
from tests.paper_pipeline_evidence import financial_state,bars_content_hash


async def prepare_independent_revision(mined,fixture,connection):
    from platforms.data_hub.application.snapshot_service import SnapshotRequest
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    from platforms.factor_hub.domain.mining_contracts import MiningRequest,PublishRevision
    library,worker,config,_,original=mined
    bars=tuple(replace(bar,open_time=bar.open_time-timedelta(days=728),close_time=bar.close_time-timedelta(days=728)) for bar in fixture.bars)
    assert bars[-1].close_time<fixture.bars[0].open_time
    await connection.execute("update market.market_calendars set effective_from='2023-01-01' where calendar_id='CONTROLLED_F1'")
    await connection.executemany("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,
        session_no,open_at,close_at,is_trading_day) values('CONTROLLED_F1','v1',$1,1,$2,$3,true)""",
        [(bar.open_time.date(),bar.open_time,bar.close_time) for bar in bars])
    query=fixture.snapshots._query_bars.execute
    previous=query.return_value
    try:
        query.return_value=SimpleNamespace(bars=bars)
        snapshot=await fixture.snapshots.create(SnapshotRequest('parquet_replay',bars[0].instrument_id,CanonicalTimeframe.D1,
            min_bars=300,max_bars=300),idempotency_key='pipeline-disjoint-revision-two')
    finally:query.return_value=previous
    run=await worker.repository.create(MiningRequest.model_validate({**config.canonical(),
        'snapshot_id':snapshot['snapshot_id'],'research_series_id':'pipeline-disjoint-revision-two'}),'pipeline-disjoint-revision-two')
    await worker.run_once()
    run=await worker.repository.get(run['run_id'])
    assert run['state']=='SUCCEEDED' and run['summary']['validated_count']>=1
    chosen=next(row for row in run['summary']['registered'] if row['factor_id']==str(original.factor_id) and row['passed'])
    assert chosen['revision']==original.revision+1
    return PublishRevision(**{key:chosen[key] for key in ('factor_id','revision','validation_report_id')})


class PaperPolicyFault:
    MODES={'invalid-notifications','paused-strategy','paused-binding','revoked-research','new-factor-revision'}

    def __init__(self,mode,*,connection,broker,directory,bars,facts,seed_bars,binding,authoring,bindings,library,new_publication=None,**_):
        if mode not in self.MODES:raise ValueError('Unknown policy fault')
        self.mode=mode;self.connection=connection;self.broker=broker;self.directory=directory;self.bars=bars
        self.facts=facts;self.seed_bars=seed_bars;self.binding=binding;self.authoring=authoring
        self.bindings=bindings;self.library=library;self.new_publication=new_publication

    async def before_bar(self,index):
        if self.mode=='invalid-notifications':
            if index==0:await self.invalid_notifications()
            return
        if index!=1:return
        if self.mode=='paused-strategy':await self.authoring.set_state(self.binding['strategy_id'],'PAUSED')
        elif self.mode=='paused-binding':await self.bindings.set_state(self.binding['binding_id'],'PAUSED',key='pipeline-pause-binding')
        elif self.mode=='revoked-research':
            await self.connection.execute("update market.data_profiles set allow_research=false where provider_id='parquet_replay'")
        else:
            receipt=await self.library.publish(self.new_publication,'pipeline-new-factor-publication')
            assert receipt['factor_revision']==2
            current=await self.connection.fetchval('select factor_proofs from strategy.paper_execution_bindings where binding_id=$1::uuid',self.binding['binding_id'])
            if isinstance(current,str):current=json.loads(current)
            assert current['momentum']['revision']==1
            (self.directory/'fault-boundary-observation.json').write_text(json.dumps({
                'point':'NEW_FACTOR_REVISION_PUBLISHED','new_revision':2,'binding_revision':1},indent=2))

    async def after_ingested(self,index):pass

    async def after_bar(self,index):
        if index!=1 or self.mode in {'invalid-notifications','new-factor-revision'}:return
        assert await self.connection.fetchval('select count(*) from trading.fills')==1
        assert await self.connection.fetchval('select sum(quantity) from trading.fills')==100
        assert await self.connection.fetchval('select count(*) from trading.orders')==1
        signal=await self.connection.fetchrow('select state,result_json from strategy.paper_signal_runs where open_time=$1',self.bars[index].open_time)
        if self.mode=='revoked-research':
            assert signal['state']=='BLOCKED' and json.loads(signal['result_json'])['reason']=='SOURCE_USE_DENIED'
            await self.connection.execute("update market.data_profiles set allow_research=true where provider_id='parquet_replay'")
        else:
            assert signal is None
            if self.mode=='paused-strategy':await self.authoring.set_state(self.binding['strategy_id'],'ACTIVE')
            else:
                receipt=await self.bindings.set_state(self.binding['binding_id'],'ACTIVE',key='pipeline-resume-binding')
                assert datetime.fromisoformat(receipt['binding']['effective_from'])>self.bars[index].close_time
                # Explicit fixture clock, just like initial approval: production
                # resume uses DB time and never accepts a historical cursor.
                await self.connection.execute('update strategy.paper_execution_bindings set effective_from=$2 where binding_id=$1::uuid',
                    self.binding['binding_id'],self.bars[index].close_time)
        (self.directory/'fault-boundary-observation.json').write_text(json.dumps({
            'point':self.mode,'new_orders':0,'existing_order_filled':100,'resumed_for_next_bar':True},indent=2))

    async def invalid_notifications(self):
        from aiokafka import AIOKafkaProducer
        from platforms.shared.kernel.market_stream import market_stream_key
        rejected,_=await receiver(self.broker,'owned-raw-conflict-observer','market.raw.rejected.v1')
        producer=AIOKafkaProducer(bootstrap_servers=self.broker,acks='all')
        before=await financial_state(self.connection)
        await producer.start()
        try:
            seed=self.seed_bars[-1]
            query={'provider_id':seed.source.provider_id,'instrument_id':seed.instrument_id,'timeframe':seed.timeframe.value,
                'start_at':seed.open_time,'end_at':seed.open_time,'revision':seed.revision,'limit':1}
            prior=await self.facts.read_closed_bars(**query)
            conflict=replace(seed,close=seed.close+Decimal('.01'))
            event=EventEnvelope.create('market.raw.normalized.v1',{'asset_class':'EQUITY','ingestion_batch_id':str(uuid4()),
                'bar':conflict.to_dict()},tenant_id=LOCAL_TENANT_ID,dedup_key='controlled-conflict:'+uuid4().hex)
            wire=json.dumps(event.to_dict()).encode()
            await producer.send_and_wait(event.event_type,wire,key=market_stream_key(LOCAL_TENANT_ID,event.event_type,event.payload).encode())
            rejected_event=json.loads((await asyncio.wait_for(rejected.getone(),15)).value)
            assert rejected_event['payload']['reason_code']=='REVISION_CONFLICT'
            assert rejected_event['payload']['input_sha256']==hashlib.sha256(wire).hexdigest()
            import base64
            assert base64.b64decode(rejected_event['payload']['input_base64'])==wire
            after=await self.facts.read_closed_bars(**query)
            assert len(prior.bars)==len(after.bars)==1
            assert bars_content_hash([row.to_dict() for row in prior.bars])==bars_content_hash([row.to_dict() for row in after.bars])
            bar=self.bars[0]
            reference={'provider_id':bar.source.provider_id,'instrument_id':bar.instrument_id,'timeframe':bar.timeframe.value,
                'open_time':bar.open_time.isoformat(),'revision':bar.revision}
            events=[]
            for changes,version in (({'provider_id':'controlled-unknown-source'},1),({'revision':bar.revision+1},1),({},99)):
                event=EventEnvelope.create('market.bar.closed.v1',{**reference,**changes},tenant_id=LOCAL_TENANT_ID,
                    dedup_key='controlled-invalid-notification:'+uuid4().hex)
                value=event.to_dict();value['schema_version']=version
                raw=json.dumps(value).encode()
                await producer.send_and_wait(event.event_type,raw)
                events.append(hashlib.sha256(raw).hexdigest())
            async with asyncio.timeout(15):
                while True:
                    rows=await self.connection.fetch('select state,reason,failure_reason from core.consumer_deliveries where raw_sha=any($1::text[])',events)
                    if len(rows)==3 and all(row['state']=='QUARANTINED' for row in rows):break
                    await asyncio.sleep(.05)
            assert {row['reason'] for row in rows}=={'DATA_USE_DENIED','PROCESSING_RETRY_LIMIT','EVENT_SCHEMA_REJECTED'}
            exhausted=next(row for row in rows if row['reason']=='PROCESSING_RETRY_LIMIT')
            assert exhausted['failure_reason']=='EXACT_FACT_NOT_READY'
            assert await financial_state(self.connection)==before
            (self.directory/'fault-boundary-observation.json').write_text(json.dumps({
                'point':'INVALID_RAW_AND_CLOSED_INPUTS','raw_reason':'REVISION_CONFLICT','raw_original_retained':True,
                'closed_reasons':sorted(row['reason'] for row in rows),'retry_failure_reason':exhausted['failure_reason'],
                'quarantine_retained':3,'financial_unchanged':True},indent=2))
        finally:await producer.stop();await rejected.stop()
