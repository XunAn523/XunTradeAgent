"""Real, ownership-checked infrastructure faults and Kafka group recovery."""
import asyncio
from contextlib import asynccontextmanager,suppress
import json,os,subprocess
from uuid import uuid4

import pytest

from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.stack_runtime import owned_stack
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
from platforms.shared.kernel.dispatch import CONTRACTS
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker

pytestmark=pytest.mark.integration


@asynccontextmanager
async def paused(service):
    lab=owned_stack();identifier=lab['services'][service]
    await asyncio.to_thread(subprocess.run,['docker','pause',identifier],check=True,capture_output=True)
    try:yield
    finally:
        row=json.loads(await asyncio.to_thread(subprocess.check_output,['docker','inspect',identifier],text=True))[0]
        assert row['Config']['Labels']['xuntrade.stack-lab']==lab['token']
        await asyncio.to_thread(subprocess.run,['docker','unpause',identifier],check=True,capture_output=True)


async def eventually(check,timeout=20):
    async with asyncio.timeout(timeout):
        while not await check():await asyncio.sleep(.05)


async def test_broker_backlog_restart_and_committed_effect_before_ack(dispatch_environment):
    from aiokafka import AIOKafkaConsumer
    from aiokafka.structs import TopicPartition
    from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
    from apps.operations_service.kafka_observation import observe_kafka
    from platforms.shared.adapters.postgres.runtime_status_repository import RuntimeStatusRepository
    repository=DispatchRepository(dispatch_environment);pool=await repository.pool()
    await pool.execute('create table core.controlled_dispatch_effects(dispatch_id uuid primary key)')
    contract=CONTRACTS['market-interactive'];group='controlled-restart-'+uuid4().hex
    consumer=AIOKafkaConsumer(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],group_id=group,enable_auto_commit=False)
    await consumer.start()
    try:
        consumer.assign([TopicPartition(topic,part) for topic in (contract.topic,contract.retry_topic) for part in range(3)])
        await consumer.seek_to_end();await consumer.commit()
    finally:await consumer.stop()
    publisher=KafkaOutboxPublisher(PublisherSettings(dispatch_environment,os.environ['KAFKA_BOOTSTRAP_SERVERS']))
    await publisher.start()
    running=None;first_effect=asyncio.Event();block=asyncio.Event()
    calls=[]
    async def handler(grant):
        identifier=str(grant['dispatch_id']);calls.append(identifier)
        async with pool.acquire() as connection,connection.transaction():
            await DispatchRepository.fence(connection,identifier,str(grant['lease_token']))
            await connection.execute('insert into core.controlled_dispatch_effects values($1::uuid) on conflict do nothing',identifier)
        if not first_effect.is_set():
            first_effect.set();await block.wait()
        return True
    try:
        identifiers=[await repository.enqueue('market-interactive','controlled-'+str(i),'backlog-'+str(i),{'synthetic':True}) for i in range(24)]
        assert await publisher.publish_once()==24
        lag=await observe_kafka(os.environ['KAFKA_BOOTSTRAP_SERVERS'],[('controlled',group,contract.topic)])
        assert lag[0]['lag_records']==24
        status=RuntimeStatusRepository(dispatch_environment,'unused')
        try:assert sum(row['tasks'] for row in await status.dispatch_snapshot() if row['state']=='PENDING')==24
        finally:await status.close()
        worker=KafkaDispatchWorker(dispatch_environment,('market-interactive',),handler,group=group)
        running=asyncio.create_task(worker.run())
        await asyncio.wait_for(first_effect.wait(),15)
        running.cancel()
        with suppress(asyncio.CancelledError):await running
        # Controlled crash boundary: real PG business transaction committed, dispatch and Kafka acknowledgement absent.
        await pool.execute("update core.dispatch_tasks set lease_until=clock_timestamp()-interval '1 second',next_delivery_at=clock_timestamp()-interval '1 second' where state='RUNNING'")
        assert await repository.recover_due()==1
        await publisher.publish_once();block.set()
        restarted=KafkaDispatchWorker(dispatch_environment,('market-interactive',),handler,group=group)
        running=asyncio.create_task(restarted.run())
        async def done():return await pool.fetchval("select count(*) from core.dispatch_tasks where state='SUCCEEDED'")==24
        await eventually(done)
        assert await pool.fetchval('select count(*) from core.controlled_dispatch_effects')==24
        assert len(calls)==25
        async def drained():
            values=await observe_kafka(os.environ['KAFKA_BOOTSTRAP_SERVERS'],[('controlled',group,contract.topic),('controlled',group,contract.retry_topic)])
            return all(row['lag_records']==0 for row in values)
        await eventually(drained)
    finally:
        if running:
            running.cancel()
            with suppress(asyncio.CancelledError):await running
        await publisher.close();await repository.close()


@pytest.mark.parametrize('service',['redis','coordination','postgres','clickhouse','kafka'])
async def test_physical_disconnect_is_detected_and_recovers(dispatch_environment,tmp_path,monkeypatch,service):
    from apps.operations_service.bootstrap import RuntimeOperations
    from platforms.shared.adapters.cache import RedisJsonCache,CacheUnavailable
    from platforms.shared.adapters.analytics import AnalyticsStore,AnalyticsUnavailable
    from apps.operations_service.kafka_observation import observe_kafka
    operations=RuntimeOperations();cache=RedisJsonCache.configured('fault-'+uuid4().hex)
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'))
    analytics=AnalyticsStore(dispatch_environment)
    probes={'redis':operations._redis,'coordination':operations._redis,'postgres':operations._postgres,
        'clickhouse':operations._clickhouse,'kafka':lambda:observe_kafka(os.environ['KAFKA_BOOTSTRAP_SERVERS'],[],required_topics=(CONTRACTS['agent'].topic,))}
    try:
        await probes[service]()
        async with paused(service):
            with pytest.raises(Exception):
                async with asyncio.timeout(4):await probes[service]()
            if service=='redis':
                with pytest.raises(CacheUnavailable):await cache.get('unavailable')
            if service=='clickhouse':
                # Reuse an already-connected real client, so the fault covers active connection loss.
                with pytest.raises((AnalyticsUnavailable,TimeoutError)):
                    async with asyncio.timeout(4):await analytics.read_series(str(uuid4()))
        await probes[service]()
        if service=='redis':
            await cache.set('restored',{'synthetic':True},10)
            assert await cache.get('restored')=={'synthetic':True}
    finally:await operations.close();await cache.close();await analytics.close()


async def test_interrupted_remote_agent_is_failed_without_selecting_model(dispatch_environment,tmp_path,monkeypatch):
    from apps.market_gateway.bootstrap import build_services
    from apps.agent_service.bootstrap import build_agent_services
    from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputRequest
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'));monkeypatch.setenv('AGENT_AUDIT_DIR',str(tmp_path/'audit'))
    market=build_services();agent=build_agent_services(market);repository=DispatchRepository(dispatch_environment)
    try:
        snapshot=await agent.inputs.resolve(AnalysisInputRequest('parquet_replay','EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,60))
        await agent.runs.register_snapshot(snapshot)
        run,_=await agent.runs.enqueue(workspace_id='local-default',thread_id=None,mode=next(iter(snapshot.profile.allowed_run_modes)),
            snapshot_id=snapshot.snapshot_id,snapshot_hash=snapshot.snapshot_hash,objective='synthetic interrupted request',idempotency_key='unknown-remote')
        pool=await repository.pool()
        # Record an interrupted external request; no external model is ever constructed or called.
        await pool.execute("update public.analysis_runs set model_provider_id='controlled-remote-interrupted' where run_id=$1",run.run_id)
        await pool.execute("update core.dispatch_tasks set delivery_count=1 where aggregate_id=$1",run.run_id)
        identifier=await pool.fetchval("select dispatch_id from core.dispatch_tasks where aggregate_id=$1",run.run_id)
        def forbidden(*args):raise AssertionError('Interrupted paid request must not select or call any model')
        monkeypatch.setattr(agent.runs,'_select_engine',forbidden)
        worker,_=await kafka_delivery(dispatch_environment,'agent',str(identifier),agent.runs.execute_queued)
        await worker.repository.close()
        result=await agent.runs.get(run.run_id)
        assert result.state.value=='failed' and result.error['code']=='MODEL_RESULT_UNKNOWN'
        assert await pool.fetchval('select count(*) from trading.orders')==0
    finally:await repository.close();await agent.close();await market.close()


async def test_interactive_collection_is_not_blocked_by_background_backlog(dispatch_environment):
    from aiokafka import AIOKafkaConsumer
    from aiokafka.structs import TopicPartition
    from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
    kinds=('market-interactive','market-detail','market-background');group='controlled-priority-'+uuid4().hex
    consumer=AIOKafkaConsumer(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],group_id=group,enable_auto_commit=False)
    await consumer.start()
    try:
        consumer.assign([TopicPartition(topic,partition) for kind in kinds for topic in (CONTRACTS[kind].topic,CONTRACTS[kind].retry_topic) for partition in range(3)])
        await consumer.seek_to_end();await consumer.commit()
    finally:await consumer.stop()
    repository=DispatchRepository(dispatch_environment);calls=[]
    publisher=KafkaOutboxPublisher(PublisherSettings(dispatch_environment,os.environ['KAFKA_BOOTSTRAP_SERVERS']))
    await publisher.start();running=None
    async def handler(grant):calls.append(grant['kind']);return True
    try:
        for index in range(10):await repository.enqueue('market-background',str(index),'background-'+str(index),{'synthetic':True})
        await repository.enqueue('market-interactive','interactive','interactive',{'synthetic':True})
        assert await publisher.publish_once()==11
        worker=KafkaDispatchWorker(dispatch_environment,kinds,handler,group=group)
        running=asyncio.create_task(worker.run())
        async def done():return len(calls)==11
        await eventually(done)
        assert calls.index('market-interactive')<=1
    finally:
        if running:
            running.cancel()
            with suppress(asyncio.CancelledError):await running
        await repository.close();await publisher.close()


async def test_preserved_schema_less_events_publish_to_real_broker(dispatch_environment):
    from aiokafka import AIOKafkaConsumer
    from aiokafka.structs import TopicPartition
    from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
    from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository,LOCAL_TENANT_ID
    from platforms.shared.kernel.events import EventEnvelope
    topics=('backtest.run.completed.v1','strategy.revision.published.v1','strategy.signal.generated.v1','strategy.signal.created.v1')
    consumer=AIOKafkaConsumer(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],enable_auto_commit=False)
    await consumer.start();repository=PostgresOutboxRepository(dispatch_environment)
    publisher=KafkaOutboxPublisher(PublisherSettings(dispatch_environment,os.environ['KAFKA_BOOTSTRAP_SERVERS']))
    try:
        consumer.assign([TopicPartition(topic,partition) for topic in topics for partition in range(3)])
        await consumer.seek_to_end();await publisher.start()
        ids=set()
        for topic in topics:
            event=EventEnvelope.create(topic,{'controlled_synthetic':True},dedup_key=str(uuid4()),tenant_id=LOCAL_TENANT_ID)
            ids.add(event.event_id);await repository.append(event,aggregate_type='historical-test',aggregate_id=event.event_id)
        assert await publisher.publish_once()==4
        received=set()
        async with asyncio.timeout(10):
            while received!=ids:
                for records in (await consumer.getmany(timeout_ms=500)).values():
                    received.update(json.loads(record.value)['event_id'] for record in records)
    finally:await consumer.stop();await repository.close();await publisher.close()
