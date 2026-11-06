"""Real PG, source authorization, snapshots and broker; controlled event-time clocks."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal as D
import json
from types import SimpleNamespace

import pytest
import pytest_asyncio

from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.shared.adapters.postgres.consumer_repository import PostgresConsumerRepository
from platforms.trading_hub.application.closed_bar_consumer import ClosedBarConsumer,ConsumptionBudget
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from platforms.trading_hub.application.paper_strategy_router import PaperStrategyRouter
from tests.integration.test_paper_strategy_bindings import bindings,publish
from tests.market_consumer_support import message
from tests.integration.test_factor_library import mined
from tests.integration.test_kafka_consumption import broker,receiver


class HistoryFeed:
    def __init__(self,bars):self.bars=bars;self.missing_history=set();self.queries=[]
    async def read_closed_bars(self,**query):
        self.queries.append(query)
        exact=query.get('start_at')==query.get('end_at')
        rows=tuple(row for row in self.bars if row.source.provider_id==query['provider_id'] and row.instrument_id==query['instrument_id']
            and row.timeframe.value==query['timeframe'] and (query.get('start_at') is None or row.open_time>=query['start_at'])
            and (query.get('end_at') is None or row.open_time<=query['end_at'])
            and (query.get('revision') is None or row.revision==query['revision']) and (exact or row.open_time not in self.missing_history))[-query['limit']:]
        return HistoryRead(rows,{row.open_time.isoformat():row.revision for row in rows},{'AVAILABLE':len(rows)})


def incoming(bar,offset=0):
    return message(offset=offset,reference={'provider_id':bar.source.provider_id,'instrument_id':bar.instrument_id,
        'timeframe':bar.timeframe.value,'open_time':bar.open_time.isoformat(),'revision':bar.revision})


@pytest_asyncio.fixture
async def routing(bindings,f1_fixture,fresh_database_url):
    b=bindings
    # Use deterministic decisions independently of the synthetic trend's EMA phase.
    await b.authoring.save_draft(b.strategy_id,b.source.replace('ctx.close > ctx.ema(20)','ctx.close >= 20').replace('ctx.close < ctx.ema(20)','ctx.close < 20').replace('time_in_force="DAY"','time_in_force="GTC"'))
    await b.authoring.validate(b.strategy_id);await b.authoring.publish(b.strategy_id)
    approved=await b.service.enable(b.strategy_id,2,b.seed,key='routing-explicit-approval')
    binding=approved['binding']
    bars=[];day=f1_fixture.bars[-1].open_time
    while len(bars)<4:
        day+=timedelta(days=1)
        if day.weekday()<5:
            bars.append(replace(f1_fixture.bars[-1],open_time=day,close_time=day+timedelta(hours=5,minutes=30),
                open=D('20'),high=D('20.1'),low=D('19.9'),close=D('20'),volume=D('2000') if len(bars)==1 else D('1000000')))
    await b.connection.executemany("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,session_no,open_at,close_at,is_trading_day)
        values('CONTROLLED_F1','v1',$1,1,$2,$3,true)""",[(bar.open_time.date(),bar.open_time,bar.close_time) for bar in bars])
    # Fixture-only simulation time: production never accepts a backdated activation.
    await b.connection.execute('update strategy.paper_execution_bindings set effective_from=$2 where binding_id=$1::uuid',binding['binding_id'],f1_fixture.bars[-1].close_time)
    reader=HistoryFeed(tuple(bars));matcher=PostgresPaperMatchingService(fresh_database_url)
    repository=PostgresConsumerRepository(fresh_database_url)
    router=PaperStrategyRouter(bindings=b.service,snapshots=f1_fixture.snapshots,factor_library=None,reader=reader,writer=matcher.writer)
    processor=ClosedBarConsumer(repository=repository,reader=reader,matcher=matcher,router=router)
    async def stamp_test_acceptance():
        # All rows belong to this fresh fixture. Keep receipt/acceptance logic real,
        # and move only the test simulation's eligibility clock to its decision close.
        await b.connection.execute("""update trading.orders o set submitted_at=(i.quote_snapshot->>'observed_at')::timestamptz
            from trading.order_intents i where i.order_intent_id=o.order_intent_id and i.source_type='STRATEGY'""")
    try:
        yield SimpleNamespace(**vars(b),bars=bars,reader=reader,matcher=matcher,repository=repository,router=router,
            processor=processor,binding=binding,stamp=stamp_test_acceptance)
    finally:
        await repository.close();await matcher.close()


@pytest.mark.integration
@pytest.mark.parametrize('f1_fixture',['EQUITY:CN.SSE:600519','EQUITY:CN.SSE:600518'],indirect=True)
async def test_closed_events_route_actual_position_and_pending_delta_once(routing):
    r=routing
    first=await r.processor.process(incoming(r.bars[0]))
    assert first['state']=='SUCCEEDED',first
    signal=first['result']['strategy_signal']
    assert signal['state']=='SUCCEEDED' and signal['order_id'],signal
    intent=await r.connection.fetchrow('select * from trading.order_intents')
    assert intent['source_type']=='STRATEGY' and intent['source_id']==signal['signal_id'] and intent['quantity']==10000
    assert await r.connection.fetchval('select count(*) from trading.fills')==0
    await r.stamp()
    second=await r.processor.process(incoming(r.bars[1],1))
    assert second['state']=='SUCCEEDED',second
    assert second['result']['strategy_signal']['order_id'] is None
    assert await r.connection.fetchval('select count(*) from trading.order_intents')==1
    assert await r.connection.fetchval('select sum(quantity) from trading.fills')==100
    repeated=await r.processor.process(incoming(r.bars[1],2))
    assert repeated['reason']=='DUPLICATE_BAR'
    third=await r.processor.process(incoming(r.bars[2],3))
    assert third['state']=='SUCCEEDED',third
    assert await r.connection.fetchval('select count(*) from trading.fills')==2
    assert await r.connection.fetchval("select count(*) from trading.order_intents where side='BUY'")==1
    await r.stamp()
    fourth=await r.processor.process(incoming(r.bars[3],4))
    assert fourth['state']=='SUCCEEDED',fourth
    assert await r.connection.fetchval('select net_quantity from trading.positions')==9900
    assert await r.connection.fetchval('select available_cash from trading.account_balances')==D('801832.97')
    assert await r.connection.fetchval('select count(*) from strategy.paper_signal_runs')==4
    for row in await r.connection.fetch('select * from strategy.paper_signal_runs'):
        from platforms.trading_hub.domain.execution_contracts import execution_hash
        assert execution_hash(json.loads(row['input_json']))==row['input_hash']
        assert execution_hash(json.loads(row['result_json']))==row['result_hash']
    assert await r.connection.fetchval('select sum(amount) from trading.cash_ledger_entries')==await r.connection.fetchval('select available_cash from trading.account_balances')


@pytest.mark.integration
async def test_routing_and_market_effect_roll_back_together_then_retry(routing):
    r=routing
    original=r.router.route
    async def interrupted(connection,prepared,bar):
        result=await original(connection,prepared,bar)
        assert result['order_id']
        raise RuntimeError('controlled failure after signal and order writes')
    r.router.route=interrupted
    event=incoming(r.bars[0])
    waiting=await r.processor.process(event)
    assert waiting['state']=='WAITING_FOR_DATA'
    for table in ('strategy.paper_signal_runs','trading.orders','core.consumer_market_effects','trading.paper_market_bars'):
        assert await r.connection.fetchval('select count(*) from '+table)==0
    r.router.route=original
    succeeded=await r.processor.process(event)
    assert succeeded['state']=='SUCCEEDED' and succeeded['result']['strategy_signal']['order_id']
    assert await r.connection.fetchval('select count(*) from strategy.paper_signal_runs')==1
    assert await r.connection.fetchval('select count(*) from trading.orders')==1


@pytest.mark.integration
async def test_missing_history_waits_and_pause_prevents_prepared_dispatch(routing):
    r=routing
    r.reader.missing_history={r.bars[0].open_time}
    waiting=await r.processor.process(incoming(r.bars[1]))
    assert waiting['state']=='WAITING_FOR_DATA' and waiting['reason']=='STRATEGY_HISTORY_OR_PREPARATION_NOT_READY'
    assert await r.connection.fetchval('select count(*) from trading.orders')==0
    r.reader.missing_history=set()
    prepared=await r.router.prepare(r.bars[0])
    await r.service.set_state(r.binding['binding_id'],'PAUSED',key='pause-after-preparation')
    async with (await r.repository.pool()).acquire() as connection:
        async with connection.transaction():
            assert await r.router.route(connection,prepared,r.bars[0]) is None
    assert await r.connection.fetchval('select count(*) from trading.orders')==0


@pytest.mark.integration
async def test_activation_cursor_excludes_historical_backlog(routing):
    r=routing
    await r.connection.execute('update strategy.paper_execution_bindings set effective_from=clock_timestamp()')
    for index,bar in enumerate(r.bars):
        result=await r.processor.process(incoming(bar,index))
        assert result['state']=='SUCCEEDED' and result['result']['strategy_signal'] is None
    assert await r.connection.fetchval('select count(*) from trading.orders')==0
    assert await r.connection.fetchval('select count(*) from strategy.paper_signal_runs')==0


@pytest.mark.integration
async def test_ten_deliveries_share_one_signal_and_order(routing):
    r=routing
    results=await asyncio.gather(*(r.processor.process(incoming(r.bars[0],index)) for index in range(10)))
    assert all(result['state']=='SUCCEEDED' for result in results),results
    assert await r.connection.fetchval('select count(*) from strategy.paper_signal_runs')==1
    assert await r.connection.fetchval('select count(*) from trading.orders')==1
    assert await r.connection.fetchval('select count(*) from core.consumer_market_effects')==1
    assert await r.connection.fetchval('select count(*) from core.consumer_deliveries')==10


@pytest.mark.integration
@pytest.mark.parametrize('partially_filled',[False,True])
async def test_exit_rule_cancels_owned_entry_residual_before_sizing_exit(routing,partially_filled):
    r=routing
    first=await r.processor.process(incoming(r.bars[0]))
    origin=first['result']['strategy_signal']['order_id']
    if partially_filled:await r.stamp()
    changed=replace(r.bars[1],close=D('19.99'))
    r.reader.bars=(r.bars[0],changed,*r.bars[2:])
    exited=await r.processor.process(incoming(changed,1))
    assert exited['state']=='SUCCEEDED',exited
    assert await r.connection.fetchval('select status from trading.orders where order_id=$1::uuid',origin)=='CANCELLED'
    signal=exited['result']['strategy_signal']
    assert signal['result']['action']=='EXIT_LONG'
    if partially_filled:
        assert signal['result']['plan']['quantity']=='100' and signal['result']['plan']['side']=='SELL'
        assert signal['order_id']
    else:
        assert signal['order_id'] is None and signal['result']['plan']['reason']=='TARGET_ALREADY_COVERED'
    assert await r.connection.fetchval("select count(*) from trading.order_intents where side='BUY'")==1


@pytest.mark.integration
async def test_effect_deadline_rolls_back_automatic_order_and_preserves_retry(routing):
    r=routing
    original=r.router.route
    written=asyncio.Event()
    async def slow(connection,prepared,bar):
        result=await original(connection,prepared,bar)
        assert result['order_id']
        written.set()
        await asyncio.sleep(2)
        return result
    r.router.route=slow
    r.processor.budget=ConsumptionBudget(effect_timeout_seconds=1)
    event=incoming(r.bars[0])
    waiting=await r.processor.process(event)
    assert waiting['state']=='WAITING_FOR_DATA'
    assert written.is_set()
    assert await r.connection.fetchval('select count(*) from trading.orders')==0
    assert await r.connection.fetchval('select count(*) from strategy.paper_signal_runs')==0
    r.router.route=original
    r.processor.budget=ConsumptionBudget()
    assert (await r.processor.process(event))['state']=='SUCCEEDED'


@pytest.mark.integration
async def test_factor_use_restriction_blocks_new_signal_but_not_existing_order_management(routing):
    r=routing
    first=await r.processor.process(incoming(r.bars[0]))
    assert first['result']['strategy_signal']['order_id']
    await r.stamp()
    await r.connection.execute("update market.data_profiles set allow_research=false where provider_id='parquet_replay'")
    next_=await r.processor.process(incoming(r.bars[1],1))
    assert next_['state']=='SUCCEEDED',next_
    assert next_['result']['matched_count']==1
    assert next_['result']['strategy_signal']['state']=='BLOCKED'
    assert next_['result']['strategy_signal']['result']['reason']=='SOURCE_USE_DENIED'
    assert await r.connection.fetchval('select count(*) from trading.orders')==1
    assert await r.connection.fetchval('select sum(quantity) from trading.fills')==100


@pytest.mark.integration
@pytest.mark.parametrize('f1_fixture',['EQUITY:CN.SSE:600519','EQUITY:CN.SSE:600518'],indirect=True)
async def test_fixed_factor_is_evaluated_without_training_and_rechecked_after_preparation(routing,f1_fixture,mined):
    r=routing
    library,_,_,_,publication=mined
    await library.publish(publication,'automatic-fixed-factor-publication')
    r.authoring._factor_library=library;r.service.factor_library=library;r.router.library=library
    await r.service.set_state(r.binding['binding_id'],'PAUSED',key='switch-to-factor-strategy')
    source=r.source.replace('inputs={"ema_fast": 6, "ema_slow": 20}',
        'inputs='+repr({'factors':{'momentum':{'factor_id':str(publication.factor_id),'revision':publication.revision}}})).replace(
        'ctx.close > ctx.ema(20)','ctx.factor("momentum") > -100000').replace('ctx.close < ctx.ema(20)','False').replace('time_in_force="DAY"','time_in_force="GTC"')
    strategy_id=await publish(r.authoring,source)
    fixed=(await r.service.enable(strategy_id,1,r.seed,key='automatic-factor-binding'))['binding']
    await r.connection.execute('update strategy.paper_execution_bindings set effective_from=$2 where binding_id=$1::uuid',fixed['binding_id'],f1_fixture.bars[-1].close_time)
    result=await r.processor.process(incoming(r.bars[0]))
    signal=result['result']['strategy_signal']
    assert signal['state']=='SUCCEEDED' and signal['order_id'],result
    row=await r.connection.fetchrow('select * from strategy.paper_signal_runs')
    comparison=await library.evaluate(str(publication.factor_id),publication.revision,snapshot_id=str(row['dataset_snapshot_id']))
    assert json.loads(row['input_json'])['factor_context']['momentum']==comparison['values'][-1]
    assert await r.connection.fetchval('select count(*) from factor.mining_runs')==1
    await r.stamp()
    prepared=await r.router.prepare(r.bars[1])
    await r.connection.execute("update factor.factor_definitions set formula_hash=repeat('0',64) where factor_id=$1::uuid",str(publication.factor_id))
    original=r.router.prepare
    async def changed_after_preparation(_bar):return prepared
    r.router.prepare=changed_after_preparation
    try:
        blocked=await r.processor.process(incoming(r.bars[1],1))
        assert blocked['state']=='SUCCEEDED' and blocked['result']['matched_count']==1,blocked
        assert blocked['result']['strategy_signal']['state']=='BLOCKED'
        assert await r.connection.fetchval('select count(*) from trading.orders')==1
    finally:r.router.prepare=original


@pytest.mark.integration
async def test_quarantined_automatic_trigger_recovers_with_original_business_identity(routing,fresh_database_url):
    from platforms.shared.adapters.postgres.consumer_replay_repository import PostgresConsumerReplayRepository
    from platforms.trading_hub.application.consumer_replay_worker import ConsumerReplayWorker
    r=routing
    r.reader.missing_history={r.bars[0].open_time};r.processor.budget=ConsumptionBudget(max_attempts=1)
    event=incoming(r.bars[0])
    original=await r.processor.process(event)
    assert original['state']=='QUARANTINED'
    r.reader.missing_history=set()
    queue=PostgresConsumerReplayRepository(fresh_database_url,consumer_name=r.repository.consumer_name)
    try:
        request=await queue.submit(original['delivery_id'],reason='controlled missing history restored',request_key='automatic-trigger-recovery')
        worker=ConsumerReplayWorker(queue,lambda bound:ClosedBarConsumer(repository=bound,reader=r.reader,matcher=r.matcher,router=r.router))
        assert (await worker.run_once())['state']=='SUCCEEDED'
        assert (await queue.get_request(request['replay_id']))['state']=='SUCCEEDED'
        assert (await r.processor.process(incoming(r.bars[0],1)))['reason']=='DUPLICATE_BAR'
        assert await r.connection.fetchval('select count(*) from strategy.paper_signal_runs')==1
        assert await r.connection.fetchval('select count(*) from trading.orders')==1
        assert (await r.repository.get(original['delivery_id']))['state']=='QUARANTINED'
    finally:await queue.close()


@pytest.mark.integration
@pytest.mark.kafka
async def test_real_kafka_ack_loss_keeps_one_automatic_order_and_signal_schema(routing,broker,fresh_database_url):
    from uuid import uuid4
    from aiokafka import AIOKafkaProducer
    from aiokafka.admin import AIOKafkaAdminClient,NewTopic
    from aiokafka.errors import TopicAlreadyExistsError
    from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
    from apps.trading_service.paper_matching_worker import process_until_terminal
    from tests.contract.test_factor_event_contracts import validate
    r=routing
    group='xun-validation-'+uuid4().hex
    r.repository.consumer_name=group
    admin=AIOKafkaAdminClient(bootstrap_servers=broker)
    await admin.start()
    try:
        for topic in ('strategy.paper.signal.v1','market.snapshot.created.v1','trading.order.changed.v1'):
            try:await admin.create_topics([NewTopic(topic,num_partitions=3,replication_factor=1)])
            except TopicAlreadyExistsError:pass
    finally:await admin.close()
    consumer,keys=await receiver(broker,group)
    signals,signal_keys=await receiver(broker,'xun-validation-'+uuid4().hex,topic='strategy.paper.signal.v1')
    producer=AIOKafkaProducer(bootstrap_servers=broker,acks='all')
    publisher=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,broker))
    await producer.start();await publisher.start()
    try:
        await producer.send_and_wait('market.bar.closed.v1',incoming(r.bars[0]).value,partition=0)
        actual=await asyncio.wait_for(consumer.getone(keys[0]),timeout=10)
        committed=await r.processor.process(actual)
        assert committed['state']=='SUCCEEDED'
        assert await consumer.committed(keys[0]) is None
        # Re-deliver after business commit and before the original Kafka ACK.
        consumer.seek(keys[0],actual.offset)
        repeated=await asyncio.wait_for(consumer.getone(keys[0]),timeout=10)
        async def commit(topic,partition,offset):
            from aiokafka.structs import TopicPartition
            await consumer.commit({TopicPartition(topic,partition):offset})
        receipt=await process_until_terminal(repeated,r.processor,commit,retry_seconds=.01)
        assert receipt['state']=='SUCCEEDED' and receipt['delivery_id']==committed['delivery_id']
        assert receipt['result']['strategy_signal']==committed['result']['strategy_signal']
        assert await consumer.committed(keys[0])==actual.offset+1
        assert await publisher.publish_once()>=4
        emitted=await asyncio.wait_for(signals.getone(*signal_keys),timeout=10)
        event=json.loads(emitted.value);validate(event)
        source=json.loads(actual.value)
        assert event['causation_id']==source['event_id'] and event['correlation_id']==source['correlation_id']
        assert event['payload']['state']=='SUCCEEDED' and event['payload']['order_id']
        assert await r.connection.fetchval('select count(*) from trading.orders')==1
        assert await r.connection.fetchval('select count(*) from strategy.paper_signal_runs')==1
    finally:
        await publisher.close();await producer.stop();await consumer.stop();await signals.stop()
