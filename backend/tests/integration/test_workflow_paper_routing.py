"""Real PG/Kafka/CH; historical financial clocks are explicitly controlled."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio

from platforms.shared.adapters.postgres.consumer_repository import PostgresConsumerRepository
from platforms.shared.adapters.analytics import AnalyticsStore
from platforms.trading_hub.application.closed_bar_consumer import ClosedBarConsumer
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from platforms.workflow_hub.application.paper_router import BundlePaperRouter
from tests.integration.test_paper_strategy_routing import HistoryFeed,incoming
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.integration.test_kafka_consumption import receiver
from tests.workflow_paper_support import financial_account,accept_target


@pytest_asyncio.fixture
async def bundle_routing(dispatch_environment,f1_fixture,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    f=await financial_account(f1_fixture,numeric_bundle=True);pool=await f.repo.pool()
    seed=f.bars[-1];bars=[];day=seed.open_time
    for index in range(5):
        day+=timedelta(days=1)
        while day.weekday()>4:day+=timedelta(days=1)
        price=seed.close+Decimal('.01')*(index+1)
        bars.append(replace(seed,open_time=day,close_time=day+(seed.close_time-seed.open_time),open=price,close=price,
            high=price+Decimal('.01'),low=price-Decimal('.01'),volume=Decimal(1000000),turnover=price*1000000))
    await pool.executemany('''insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,session_no,open_at,close_at,is_trading_day)
        values('CONTROLLED_F1','v1',$1,1,$2,$3,true)''',[(bar.open_time.date(),bar.open_time,bar.close_time) for bar in bars])
    await accept_target(f,f1_fixture,seed,.25)
    reader=HistoryFeed(tuple(bars));matcher=PostgresPaperMatchingService(dispatch_environment)
    consumer=PostgresConsumerRepository(dispatch_environment)
    router=BundlePaperRouter(f.repo,f1_fixture.snapshots,reader,matcher.writer)
    async def controlled_clock(connection):
        return max([row.close_time for row in reader.bars if row.open_time in seen],default=seed.close_time)+timedelta(seconds=30)
    seen=set();router._now=controlled_clock
    processor=ClosedBarConsumer(repository=consumer,reader=reader,matcher=matcher,router=router)
    analytics=AnalyticsStore(dispatch_environment)
    try:yield SimpleNamespace(**{**vars(f),'bars':bars},reader=reader,matcher=matcher,consumer=consumer,router=router,processor=processor,pool=pool,seen=seen,events={},analytics=analytics)
    finally:await analytics.close();await consumer.close();await matcher.close();await f.repo.close()


async def process(f,index,offset=None):
    f.seen.clear()
    f.seen.add(f.bars[index].open_time)
    offset=index if offset is None else offset
    key=(index,offset)
    if key not in f.events:f.events[key]=incoming(f.bars[index],offset)
    return await f.processor.process(f.events[key])


async def test_bundle_closed_facts_fill_real_ledger_project_and_deduplicate(bundle_routing,dispatch_environment):
    f=bundle_routing
    for index in range(3):
        result=await process(f,index)
        assert result['state']=='SUCCEEDED',result
        signal=result['result']['strategy_signal']['sources']['QUANT_STRATEGY'][0]
        assert signal['target']['state']=='ACCEPTED'
        assert signal['clock_evidence']=='CONTROLLED_HISTORICAL_FIXTURE' and not signal['eligible_runtime_session']
        if index==0:assert signal['execution']['fill_id'] and result['result']['matched_count']==1
        assert (await process(f,index,10+index))['reason']=='DUPLICATE_BAR'
    assert await f.pool.fetchval('select count(*) from workflow.paper_sessions')==3
    assert await f.pool.fetchval('select count(*) from workflow.paper_targets')==4
    assert not await f.pool.fetchval("select exists(select 1 from trading.orders where status in ('ACCEPTED','PARTIALLY_FILLED'))")
    assert await f.pool.fetchval('select sum(amount) from trading.cash_ledger_entries where account_id=$1::uuid',f.account_id)==await f.pool.fetchval('select available_cash from trading.account_balances where account_id=$1::uuid',f.account_id)
    for session in await f.pool.fetch('select * from workflow.paper_sessions order by open_time'):
        task=await f.pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",str(session['projection_id']))
        worker,record=await kafka_delivery(dispatch_environment,'projection',str(task),f.analytics.project)
        try:
            assert (await f.analytics.read_series(str(session['projection_id'])))['sessions']==[json.loads(session['receipt'])]
            await worker.process(record)
        finally:await worker.repository.close()


async def test_missing_history_and_transaction_failure_preserve_retry(bundle_routing):
    f=bundle_routing
    f.reader.missing_history={f.bars[0].open_time}
    result=await process(f,1)
    assert result['state']=='WAITING_FOR_DATA',result
    assert await f.pool.fetchval('select count(*) from workflow.paper_sessions')==0
    f.reader.missing_history=set()
    original=f.router._session
    async def crash(*args,**kwargs):
        await original(*args,**kwargs)
        raise RuntimeError('controlled crash after financial and projection writes')
    f.router._session=crash
    assert (await process(f,0))['state']=='WAITING_FOR_DATA'
    for table in ('trading.orders','trading.fills','workflow.paper_sessions','workflow.paper_executions'):
        assert await f.pool.fetchval('select count(*) from '+table)==0
    f.router._session=original
    assert (await process(f,0))['state']=='SUCCEEDED'
    # A new consumer owner must receive the exact same immutable financial result.
    other=PostgresConsumerRepository(f.repo.database_url,consumer_name='bundle-restart-'+uuid4().hex)
    try:
        processor=ClosedBarConsumer(repository=other,reader=f.reader,matcher=f.matcher,router=f.router)
        assert (await processor.process(incoming(f.bars[0],20)))['state']=='SUCCEEDED'
        assert await f.pool.fetchval('select count(*) from workflow.paper_sessions')==1
        assert await f.pool.fetchval('select count(*) from trading.fills')==1
    finally:await other.close()


@pytest.mark.parametrize('control',['pause','revoke','late'])
async def test_current_authority_and_real_clock_suppress_new_targets(bundle_routing,control):
    f=bundle_routing
    if control=='pause':await f.repo.control(f.run_id,'pause')
    elif control=='revoke':
        await f.pool.execute("insert into workflow.bundle_revocations(revocation_id,bundle_id,reason) select $1::uuid,bundle_id,'CONTROLLED_REVOCATION' from workflow.paper_bindings",str(uuid4()))
    else:
        async def wall_clock(connection):return await connection.fetchval('select clock_timestamp()')
        f.router._now=wall_clock
    result=await process(f,0)
    assert result['state']=='SUCCEEDED',result
    receipt=result['result']['strategy_signal']['sources']['QUANT_STRATEGY'][0]
    assert receipt['target']['state']=='NO_TARGET'
    assert await f.pool.fetchval('select count(*) from workflow.paper_targets')==1
    if control!='late':assert await f.pool.fetchval('select count(*) from trading.fills')==0


async def test_actual_kafka_duplicate_closed_event_uses_one_target_and_fill(bundle_routing,dispatch_environment):
    from aiokafka import AIOKafkaProducer
    import os
    f=bundle_routing;address=os.environ['KAFKA_BOOTSTRAP_SERVERS'];group='bundle-routing-'+uuid4().hex
    f.consumer.consumer_name=group;consumer,keys=await receiver(address,group)
    producer=AIOKafkaProducer(bootstrap_servers=address,acks='all');await producer.start()
    try:
        f.seen.add(f.bars[0].open_time)
        raw=incoming(f.bars[0]).value
        for _ in range(2):
            await producer.send_and_wait('market.bar.closed.v1',raw,partition=0)
            message=await asyncio.wait_for(consumer.getone(keys[0]),timeout=10)
            assert (await f.processor.process(message))['state']=='SUCCEEDED'
        assert await f.pool.fetchval('select count(*) from workflow.paper_sessions')==1
        assert await f.pool.fetchval('select count(*) from trading.fills')==1
    finally:await producer.stop();await consumer.stop()


async def test_readiness_distinguishes_bundle_worker_capability(bundle_routing):
    from apps.operations_service.bootstrap import RuntimeOperations
    from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat
    f=bundle_routing;service=RuntimeOperations(cache_seconds=0)
    # Only worker-capability evaluation is under test; infrastructure health is
    # deliberately substituted and is not full-stack readiness evidence.
    async def available():return None
    service.probes={name:available for name in service.probes}
    async def state():
        status=await service.status()
        return next(row['state'] for row in status['workers'] if row['component']=='paper-matching')
    try:
        async with WorkerHeartbeat(f.repo.database_url,'paper-matching',scope_name=service.consumer_name,capabilities={'workflow_bundle_routing':False}) as worker:
            worker.mark('READY');await worker._touch()
            assert await state()=='CONFIGURATION_MISMATCH'
            worker.capabilities={'workflow_bundle_routing':True};await worker._touch()
            assert await state()=='READY'
    finally:await service.close()
