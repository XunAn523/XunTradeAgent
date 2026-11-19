"""Real Kafka + real PG, on an explicitly isolated local test broker only."""
import asyncio
import json
import os
from uuid import uuid4

import pytest
import pytest_asyncio

from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
from apps.trading_service.paper_matching_worker import process_until_terminal
from platforms.shared.kernel.events import EventEnvelope
from tests.market_consumer_support import message


@pytest_asyncio.fixture
async def broker():
    address=os.getenv('XUNTRADE_TEST_KAFKA_BOOTSTRAP_SERVERS','')
    if not address:
        pytest.skip('requires the dedicated isolated Kafka validation service')
    from tests.local_pipeline_guard import local_manifest,PORTS
    if os.getenv('XUNTRADE_TEST_STACK_MANIFEST'):
        from tests.stack_runtime import owned_stack
        lab=owned_stack();addresses={f'127.0.0.1:{lab["ports"]["kafka"]}'}
    else:
        local=local_manifest();addresses={f'127.0.0.1:{PORTS["kafka"]}'} if local else {'127.0.0.1:19094','localhost:19094'}
    assert os.getenv('XUNTRADE_TEST_KAFKA_ISOLATED')=='1' and address in addresses
    pytest.importorskip('aiokafka')
    from aiokafka.admin import AIOKafkaAdminClient,NewTopic
    from aiokafka.errors import TopicAlreadyExistsError
    admin=AIOKafkaAdminClient(bootstrap_servers=address,request_timeout_ms=5000)
    await admin.start()
    try:
        for topic in ('market.bar.closed.v1','market.raw.normalized.v1'):
            try:
                await admin.create_topics([NewTopic(topic,num_partitions=3,replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
        yield address
    finally:
        await admin.close()


async def receiver(address,group,topic='market.bar.closed.v1'):
    from aiokafka import AIOKafkaConsumer
    from aiokafka.structs import TopicPartition
    consumer=AIOKafkaConsumer(bootstrap_servers=address,group_id=group,enable_auto_commit=False,
        auto_offset_reset='earliest',request_timeout_ms=5000)
    await consumer.start()
    keys=[TopicPartition(topic,index) for index in range(3)]
    consumer.assign(keys)
    await consumer.seek_to_end(*keys)
    return consumer,keys


@pytest.mark.integration
@pytest.mark.kafka
async def test_real_broker_fact_late_and_partition_specific_ack(consumption,broker):
    from aiokafka import AIOKafkaProducer
    state=consumption
    group='xun-validation-'+uuid4().hex
    state.repository.consumer_name=group
    consumer,keys=await receiver(broker,group)
    producer=AIOKafkaProducer(bootstrap_servers=broker,acks='all')
    await producer.start()
    try:
        await producer.send_and_wait('market.bar.closed.v1',message().value,partition=1)
        unprocessed=await asyncio.wait_for(consumer.getone(keys[1]),timeout=10)
        await producer.send_and_wait('market.bar.closed.v1',message().value,partition=0)
        incoming=await asyncio.wait_for(consumer.getone(keys[0]),timeout=10)
        state.reader.missing=2
        waiting=await state.processor.process(incoming)
        assert waiting['state']=='WAITING_FOR_DATA' and await consumer.committed(keys[0]) is None
        assert await consumer.committed(keys[1]) is None
        async def commit(topic,partition,offset):
            from aiokafka.structs import TopicPartition
            await consumer.commit({TopicPartition(topic,partition):offset})
        done=await process_until_terminal(incoming,state.processor,commit,retry_seconds=.01)
        assert done['state']=='SUCCEEDED' and await consumer.committed(keys[0])==incoming.offset+1
        assert await consumer.committed(keys[1]) is None
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
        await consumer.stop()
        consumer,keys=await receiver(broker,group)
        assert await consumer.committed(keys[0])==incoming.offset+1
        # Explicitly seek the still-unacknowledged record; process only its partition.
        consumer.seek(keys[1],unprocessed.offset)
        replayed=await asyncio.wait_for(consumer.getone(keys[1]),timeout=10)
        assert replayed.offset==unprocessed.offset
    finally:
        await producer.stop()
        await consumer.stop()


class SimulatedCrash(BaseException):
    pass


@pytest.mark.integration
@pytest.mark.kafka
async def test_required_topic_probe_never_creates_a_missing_isolation_topic(broker):
    from aiokafka.admin import AIOKafkaAdminClient
    from apps.operations_service.kafka_observation import observe_kafka,KafkaTopicUnavailable
    missing='xun-validation-missing-'+uuid4().hex
    admin=AIOKafkaAdminClient(bootstrap_servers=broker,request_timeout_ms=5000)
    await admin.start()
    try:
        assert missing not in await admin.list_topics()
        assert await observe_kafka(broker,[],required_topics=('market.raw.normalized.v1',))==[]
        with pytest.raises(KafkaTopicUnavailable):
            await observe_kafka(broker,[],required_topics=(missing,))
        assert missing not in await admin.list_topics()
    finally:await admin.close()


@pytest.mark.integration
@pytest.mark.kafka
async def test_runtime_probe_checks_real_broker_without_joining_business_group(broker,monkeypatch,tmp_path):
    from apps.market_gateway.config import MarketGatewaySettings
    from apps.mvp_service.config import MvpResearchSettings
    from apps.operations_service.bootstrap import RuntimeOperations
    monkeypatch.setenv('KAFKA_BOOTSTRAP_SERVERS',broker)
    service=RuntimeOperations(MarketGatewaySettings(),MvpResearchSettings(artifact_local_dir=tmp_path))
    service.required['kafka']=True
    try:
        result=await service._probe('kafka')
        assert result['state']=='UP' and result['error_class'] is None
        monkeypatch.setenv('KAFKA_BOOTSTRAP_SERVERS','127.0.0.1:1')
        async with asyncio.timeout(4):
            unavailable=await service._probe('kafka')
        assert unavailable['state']=='UNAVAILABLE' and unavailable['error_class']
    finally:
        await service.close()


@pytest.mark.integration
@pytest.mark.kafka
async def test_two_publishers_keep_adjacent_market_bars_in_one_ordered_partition(fresh_database_url,broker):
    from tests.integration.test_ordered_market_publication import append
    from platforms.shared.kernel.market_stream import market_stream_key
    consumer,keys=await receiver(broker,'xun-validation-'+uuid4().hex,topic='market.raw.normalized.v1')
    first=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,broker))
    second=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,broker))
    await first.start(); await second.start()
    try:
        series=[await append(first._outbox,index) for index in range(3)]
        separate=await append(first._outbox,0,provider='controlled-other-source')
        published=0
        for _ in range(4):
            published+=sum(await asyncio.gather(first.publish_once(),second.publish_once()))
            if published==4:
                break
        assert published==4
        records=[await asyncio.wait_for(consumer.getone(),timeout=10) for _ in range(4)]
        wanted={row.event_id for row in series}
        ordered=[row for row in records if json.loads(row.value)['event_id'] in wanted]
        assert [json.loads(row.value)['event_id'] for row in ordered]==[row.event_id for row in series]
        assert len({row.partition for row in ordered})==1
        expected=market_stream_key(series[0].tenant_id,series[0].event_type,series[0].payload).encode()
        assert all(row.key==expected for row in ordered)
        assert {json.loads(row.value)['event_id'] for row in records}==wanted|{separate.event_id}
        other=next(row for row in records if json.loads(row.value)['event_id']==separate.event_id)
        assert other.key!=expected
    finally:
        await first.close(); await second.close(); await consumer.stop()


@pytest.mark.integration
@pytest.mark.kafka
async def test_durable_replay_recovers_acknowledged_quarantine_without_rewinding_kafka(consumption,broker,fresh_database_url):
    from aiokafka import AIOKafkaProducer
    from platforms.shared.adapters.postgres.consumer_replay_repository import PostgresConsumerReplayRepository
    from platforms.trading_hub.application.closed_bar_consumer import ClosedBarConsumer,ConsumptionBudget
    from platforms.trading_hub.application.consumer_replay_worker import ConsumerReplayWorker
    from aiokafka.structs import TopicPartition
    state=consumption
    group='xun-validation-'+uuid4().hex
    state.repository.consumer_name=group
    state.processor.budget=ConsumptionBudget(max_attempts=1)
    state.reader.missing=100
    consumer,keys=await receiver(broker,group)
    producer=AIOKafkaProducer(bootstrap_servers=broker,acks='all')
    await producer.start()
    queue=PostgresConsumerReplayRepository(fresh_database_url,consumer_name=group)
    async def commit(topic,partition,offset):
        await consumer.commit({TopicPartition(topic,partition):offset})
    try:
        await producer.send_and_wait('market.bar.closed.v1',message().value,partition=0)
        incoming=await asyncio.wait_for(consumer.getone(keys[0]),timeout=10)
        original=await process_until_terminal(incoming,state.processor,commit,retry_seconds=.01)
        assert original['state']=='QUARANTINED'
        acknowledged=await consumer.committed(keys[0])
        assert acknowledged==incoming.offset+1
        request=await queue.submit(original['delivery_id'],reason='controlled projection became available',request_key='kafka-quarantine-replay')
        state.reader.missing=0
        worker=ConsumerReplayWorker(queue,lambda bound:ClosedBarConsumer(repository=bound,reader=state.reader,matcher=state.matcher))
        recovered=await worker.run_once()
        assert recovered['state']=='SUCCEEDED' and recovered['replay_id']==request['replay_id']
        assert await consumer.committed(keys[0])==acknowledged
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
        await producer.send_and_wait('market.bar.closed.v1',incoming.value,partition=0)
        duplicate=await asyncio.wait_for(consumer.getone(keys[0]),timeout=10)
        result=await process_until_terminal(duplicate,state.processor,commit,retry_seconds=.01)
        assert result['state']=='SUCCEEDED' and result['reason']=='DUPLICATE_BAR'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
        assert (await state.repository.get(original['delivery_id']))['state']=='QUARANTINED'
    finally:
        await queue.close(); await producer.stop(); await consumer.stop()


@pytest.mark.integration
@pytest.mark.kafka
async def test_real_kafka_ack_lost_db_marker_retransmits_but_transactional_effect_occurs_once(consumption,broker,fresh_database_url,paper_market,monkeypatch):
    from datetime import timedelta
    from decimal import Decimal
    from platforms.data_hub.domain.instrument import AssetClass
    from platforms.trading_hub.adapters.brokers.paper.postgres_broker import PostgresPaperBroker
    from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
    from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce
    from tests.market_consumer_support import bar
    state=consumption
    group='xun-validation-'+uuid4().hex
    state.repository.consumer_name=group
    consumer,keys=await receiver(broker,group)
    first=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,broker,batch_size=1))
    second=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,broker,batch_size=1))
    await first.start()
    await second.start()
    paper=PostgresPaperBroker(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    await matcher.match_closed_bar(paper_market.previous)
    current=bar()
    quote=QuoteSnapshot('parquet_replay',current.instrument_id,current.timeframe,current.open,current.open_time-timedelta(days=1),'controlled-quote')
    order=await paper.submit(OrderIntent(current.instrument_id,AssetClass.EQUITY,OrderSide.BUY,OrderType.MARKET,Decimal('100'),
        None,None,None,TimeInForce.DAY,quote,str(uuid4())))
    await state.connection.execute('update trading.orders set submitted_at=$1',current.open_time-timedelta(seconds=1))
    await state.connection.execute("""insert into trading.account_balances(account_id,currency,available_cash)
        values ('00000000-0000-0000-0000-000000000010','CNY',1000000)
        on conflict(account_id,currency) do update set available_cash=1000000""")
    # The order acceptance is a seeded baseline predating this market delivery.
    await state.connection.execute("update core.outbox_events set publish_status='PUBLISHED'")
    counter=state.matcher
    class PaperAndCounter:
        async def match_closed_bar(self,item,*,connection):
            count=await matcher.match_closed_bar(item,connection=connection)
            await counter.match_closed_bar(item,connection=connection)
            return count
    state.processor.matcher=PaperAndCounter()
    payload=json.loads(message().value)['payload']
    event=EventEnvelope.create('market.bar.closed.v1',payload,dedup_key='broker-retry:'+uuid4().hex,tenant_id=state.repository.tenant_id)
    await first._outbox.append(event,aggregate_type='test_market',aggregate_id=str(uuid4()))
    async def crash_after_ack(*args):
        raise SimulatedCrash()
    monkeypatch.setattr(first._outbox,'mark_published',crash_after_ack)
    async def commit(topic,partition,offset):
        from aiokafka.structs import TopicPartition
        await consumer.commit({TopicPartition(topic,partition):offset})
    try:
        with pytest.raises(SimulatedCrash):
            await first.publish_once()
        incoming=await asyncio.wait_for(consumer.getone(),timeout=10)
        assert json.loads(incoming.value)['event_id']==event.event_id
        counter.fail=True
        waiting=await state.processor.process(incoming)
        assert waiting['state']=='WAITING_FOR_DATA'
        assert await state.connection.fetchval('select count(*) from trading.fills')==0
        assert await state.connection.fetchval('select status from trading.orders where order_id=$1::uuid',order.order_id)=='ACCEPTED'
        assert await state.connection.fetchval('select available_cash from trading.account_balances')==1000000
        counter.fail=False
        completed=await process_until_terminal(incoming,state.processor,commit,retry_seconds=.01)
        assert completed['state']=='SUCCEEDED',completed
        balance=await state.connection.fetchval('select available_cash from trading.account_balances')
        ledger_count=await state.connection.fetchval('select count(*) from trading.cash_ledger_entries')
        await state.connection.execute("update core.outbox_events set lease_until=now()-interval '1 second' where event_id=$1::uuid",event.event_id)
        assert await second.publish_once()==1
        duplicate=await asyncio.wait_for(consumer.getone(),timeout=10)
        assert duplicate.value==incoming.value and duplicate.key==incoming.key and duplicate.partition==incoming.partition
        result=await process_until_terminal(duplicate,state.processor,commit,retry_seconds=.01)
        assert result['reason']=='DUPLICATE_BAR'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
        assert await state.connection.fetchval('select count(*) from core.consumer_deliveries')==2
        assert await state.connection.fetchval('select publish_status from core.outbox_events where event_id=$1::uuid',event.event_id)=='PUBLISHED'
        assert await state.connection.fetchval('select count(*) from trading.fills')==1
        assert await state.connection.fetchval('select available_cash from trading.account_balances')==balance
        assert await state.connection.fetchval('select net_quantity from trading.positions')==100
        assert await state.connection.fetchval('select count(*) from trading.cash_ledger_entries')==ledger_count
    finally:
        await first.close()
        await second.close()
        await consumer.stop()
        await paper.close()
        await matcher.close()
