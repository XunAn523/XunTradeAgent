import asyncio
import json
import os
from types import SimpleNamespace
from uuid import uuid4

import pytest

from tests.stack_runtime import owned_stack
from tests.test_unified_stack import unified
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.dispatch import CONTRACTS,dispatch_topics
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker

pytestmark=pytest.mark.integration


@pytest.fixture
async def dispatch_environment(fresh_database_url,monkeypatch):
    lab=owned_stack()
    for key,value in unified().items():monkeypatch.setenv(key,value)
    values={'DATABASE_URL':fresh_database_url,'REDIS_URL':f'redis://127.0.0.1:{lab["ports"]["redis"]}/0',
        'REDIS_COORDINATION_URL':f'redis://127.0.0.1:{lab["ports"]["coordination"]}/0',
        'KAFKA_BOOTSTRAP_SERVERS':f'127.0.0.1:{lab["ports"]["kafka"]}',
        'CLICKHOUSE_URL':f'http://127.0.0.1:{lab["ports"]["clickhouse"]}',
        'CLICKHOUSE_USER':'default','CLICKHOUSE_PASSWORD':'test-only','AGENT_ANALYSIS_ENGINE':'deterministic'}
    for key,value in values.items():monkeypatch.setenv(key,value)
    from scripts.setup_unified_topics import main
    await main()
    yield fresh_database_url


async def kafka_delivery(database_url,kind,identifier,handler):
    """Use actual PG Outbox, Kafka producer and broker; deliver the matching fixed task."""
    from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
    from aiokafka import AIOKafkaConsumer
    from aiokafka.structs import TopicPartition
    contract=CONTRACTS[kind]
    consumer=AIOKafkaConsumer(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],enable_auto_commit=False)
    await consumer.start()
    publisher=KafkaOutboxPublisher(PublisherSettings(database_url,os.environ['KAFKA_BOOTSTRAP_SERVERS']))
    worker=KafkaDispatchWorker(database_url,(kind,),handler)
    try:
        consumer.assign([TopicPartition(topic,part) for topic in (contract.topic,contract.retry_topic) for part in range(3)])
        await consumer.seek_to_end()
        await publisher.start()
        assert await publisher.publish_once()>=1
        deadline=asyncio.get_running_loop().time()+15
        while asyncio.get_running_loop().time()<deadline:
            batches=await consumer.getmany(timeout_ms=500,max_records=100)
            for records in batches.values():
                for record in records:
                    value=json.loads(record.value)
                    if value.get('payload',{}).get('dispatch_id')==identifier:
                        await worker.process(record)
                        return worker,record
        pytest.fail('Actual Kafka delivery did not arrive')
    finally:
        await publisher.close()
        await consumer.stop()


async def test_transactional_outbox_duplicate_delivery_and_rollback(dispatch_environment):
    repository=DispatchRepository(dispatch_environment)
    calls=[]
    async def handle(grant):calls.append(grant['payload']);return True
    try:
        identifier=await repository.enqueue('market-interactive','synthetic-series','fixed-identity',{'kind':'controlled'})
        assert await repository.enqueue('market-interactive','synthetic-series','fixed-identity',{'kind':'controlled'})==identifier
        with pytest.raises(ValueError):await repository.enqueue('market-interactive','synthetic-series','fixed-identity',{'kind':'changed'})
        worker,record=await kafka_delivery(dispatch_environment,'market-interactive',identifier,handle)
        try:
            await worker.process(record)
            assert calls==[{'kind':'controlled'}]
            assert (await repository.get(identifier))['state']=='SUCCEEDED'
            async with (await repository.pool()).acquire() as connection:
                transaction=connection.transaction();await transaction.start()
                rolled=await repository.enqueue_in(connection,'market-background','s','rolled',{'kind':'controlled'})
                await transaction.rollback()
                assert await connection.fetchval('select count(*) from core.dispatch_tasks where dispatch_id=$1::uuid',rolled)==0
                assert await connection.fetchval("select count(*) from core.outbox_events where payload->>'dispatch_id'=$1",rolled)==0
        finally:await worker.repository.close()
    finally:await repository.close()


async def test_expired_owner_fenced_and_recovery_only_republishes(dispatch_environment):
    repository=DispatchRepository(dispatch_environment)
    try:
        identifier=await repository.enqueue('mining','controlled','owned',{'run_id':str(uuid4())})
        first=await repository.claim(identifier,'mining','old')
        await (await repository.pool()).execute("update core.dispatch_tasks set lease_until=clock_timestamp()-interval '1 second',next_delivery_at=clock_timestamp()-interval '1 second' where dispatch_id=$1::uuid",identifier)
        assert await repository.recover_due()==1
        assert await repository.claim(identifier,'mining','stale-message',generation=0) is None
        second=await repository.claim(identifier,'mining','new',generation=1)
        with pytest.raises(RuntimeError):await repository.finish(identifier,str(first['lease_token']),completed=True)
        await repository.finish(identifier,str(second['lease_token']),completed=True)
        assert (await repository.get(identifier))['state']=='SUCCEEDED'
    finally:await repository.close()


async def test_poison_scope_rejected_without_execution(dispatch_environment):
    calls=[]
    async def handler(grant):calls.append(grant);return True
    worker=KafkaDispatchWorker(dispatch_environment,('agent',),handler)
    record=SimpleNamespace(topic=CONTRACTS['agent'].topic,partition=0,offset=42,value=b'{invalid')
    try:
        await worker.process(record);await worker.process(record)
        assert not calls
        pool=await worker.repository.pool()
        assert await pool.fetchval('select count(*) from core.dispatch_rejections')==1
        assert await pool.fetchval('select count(*) from core.outbox_events where event_type=$1',CONTRACTS['agent'].dead_letter_topic)==1
    finally:await worker.repository.close()


async def test_agent_frozen_input_executes_from_real_kafka(dispatch_environment,tmp_path,monkeypatch):
    from apps.market_gateway.bootstrap import build_services
    from apps.agent_service.bootstrap import build_agent_services
    from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputRequest
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'))
    monkeypatch.setenv('AGENT_AUDIT_DIR',str(tmp_path/'audit'))
    market=build_services();agent=build_agent_services(market)
    repository=DispatchRepository(dispatch_environment)
    try:
        snapshot=await agent.inputs.resolve(AnalysisInputRequest('parquet_replay','EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,60))
        await agent.runs.register_snapshot(snapshot)
        run,created=await agent.runs.enqueue(workspace_id='local-default',thread_id=None,mode=next(iter(snapshot.profile.allowed_run_modes)),
            snapshot_id=snapshot.snapshot_id,snapshot_hash=snapshot.snapshot_hash,objective='controlled synthetic stability',idempotency_key='fixed-agent')
        assert created and not agent.runs._background_tasks
        identifier=await (await repository.pool()).fetchval("select dispatch_id from core.dispatch_tasks where kind='agent' and aggregate_id=$1",run.run_id)
        worker,_=await kafka_delivery(dispatch_environment,'agent',str(identifier),agent.runs.execute_queued)
        try:
            result=await agent.runs.get(run.run_id)
            assert result.state.value=='completed',result.error
            assert result.snapshot.snapshot_hash==snapshot.snapshot_hash
            assert (await repository.get(str(identifier)))['state']=='SUCCEEDED'
            assert await (await repository.pool()).fetchval('select count(*) from trading.orders')==0
        finally:await worker.repository.close()
    finally:await repository.close();await agent.close();await market.close()


async def test_collector_submits_kafka_without_an_api_background_queue(dispatch_environment):
    from unittest.mock import AsyncMock
    from platforms.data_hub.application.market_data_collector import MarketDataCollector
    from platforms.data_hub.domain.market_query import BarQuery
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    query=SimpleNamespace(execute=AsyncMock())
    collector=MarketDataCollector(query,None,None,None)
    try:
        await collector.start()
        request=BarQuery('controlled','EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,limit=60)
        await collector.request_bars(request)
        assert collector._worker is None and collector._queue.empty()
        query.execute.assert_not_awaited()
        identifier=await (await collector._dispatch.pool()).fetchval("select dispatch_id from core.dispatch_tasks where kind='market-interactive'")
        async def handler(grant):await collector.perform_payload(grant['payload']);return True
        worker,_=await kafka_delivery(dispatch_environment,'market-interactive',str(identifier),handler)
        try:
            query.execute.assert_awaited_once()
            sent=query.execute.await_args.args[0]
            assert sent.instrument_id==request.instrument_id and sent.limit==60
        finally:await worker.repository.close()
    finally:await collector.close()
