import asyncio
from contextlib import AsyncExitStack,suppress
from decimal import Decimal
import json

import httpx
import pytest

from apps.api.src.main import create_app
from apps.market_gateway.config import MarketGatewaySettings
from apps.mvp_service.config import MvpResearchSettings
from apps.operations_service.bootstrap import RuntimeOperations
from apps.operations_service.metrics import runtime_metrics
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat
from tests.integration.test_consumer_replay import quarantined,worker_for
from tests.contract.test_flink_observation import flink_rest


async def available():
    return None


def operations(database_url,tmp_path):
    return RuntimeOperations(MarketGatewaySettings(database_url=database_url),
        MvpResearchSettings(database_url=database_url,artifact_local_dir=tmp_path),cache_seconds=0)


@pytest.mark.integration
async def test_readiness_observes_real_worker_freshness_stopping_and_missing_dependencies(fresh_database_url,tmp_path,monkeypatch):
    import asyncpg
    monkeypatch.setenv('TRADING_STATE_BACKEND','postgres')
    service=operations(fresh_database_url,tmp_path)
    service.probes.update(kafka=available,clickhouse=available)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        absent=await service.status()
        assert absent['status']=='not_ready' and absent['mode']=='PAPER'
        assert {row['component'] for row in absent['workers'] if row['required'] and row['state']=='MISSING'}=={'outbox-publisher','paper-matching'}
        async with AsyncExitStack() as cleanup:
            publisher=await cleanup.enter_async_context(WorkerHeartbeat(fresh_database_url,'outbox-publisher',interval_seconds=.02))
            matcher=await cleanup.enter_async_context(WorkerHeartbeat(fresh_database_url,'paper-matching',scope_name=service.consumer_name,interval_seconds=.02))
            publisher.mark('READY');matcher.mark('READY')
            async with asyncio.timeout(8):
                while (await service.status())['status']!='ready':
                    await asyncio.sleep(.03)
            ready=await service.status()
            assert next(row for row in ready['dependencies'] if row['dependency']=='postgres')['state']=='UP'
            assert 'xuntrade_runtime_worker_ready{component="paper-matching"} 1.0' in runtime_metrics(ready).decode()
            matcher._task.cancel()
            with suppress(asyncio.CancelledError):
                await matcher._task
            await connection.execute("update core.worker_heartbeats set heartbeat_at=clock_timestamp()-interval '21 seconds' where component='paper-matching'")
            stale=await service.status()
            assert stale['status']=='not_ready'
            assert next(row for row in stale['workers'] if row['component']=='paper-matching')['state']=='STALE'
        stopped=await service.status()
        assert next(row for row in stopped['workers'] if row['component']=='outbox-publisher')['state']=='STOPPED'
    finally:
        await service.close();await connection.close()


@pytest.mark.integration
async def test_runtime_queues_are_authoritative_and_missing_database_is_not_zero(fresh_database_url,tmp_path):
    from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository
    from platforms.shared.kernel.events import EventEnvelope
    service=operations(fresh_database_url,tmp_path)
    outbox=PostgresOutboxRepository(fresh_database_url)
    try:
        event=EventEnvelope.create('test.runtime.v1',{},dedup_key='runtime-dead-letter')
        await outbox.append(event,aggregate_type='test',aggregate_id='runtime')
        owned=(await outbox.lease_batch(worker_id='controlled-observer'))[0]
        await outbox.mark_failed(owned.event_id,owned.lease_token,max_retries=1)
        snapshot=await service.status()
        assert snapshot['status']=='ready'
        assert snapshot['queues']['outbox']['dead']==1
        assert snapshot['queues']['outbox']['pending']==0
        assert snapshot['queues']['outbox']['oldest_pending_seconds']>=0
        async def unavailable():
            raise RuntimeError('postgresql://secret-user:DO_NOT_EXPOSE@private.invalid/database')
        service.probes['postgres']=unavailable
        unknown=await service.status()
        assert unknown['status']=='not_ready' and unknown['queues']['outbox'] is None
        encoded=json.dumps(unknown)+runtime_metrics(unknown).decode()
        assert 'DO_NOT_EXPOSE' not in encoded and 'private.invalid' not in encoded and 'secret-user' not in encoded
        assert 'xuntrade_runtime_outbox_count' not in runtime_metrics(unknown).decode()
    finally:
        await outbox.close();await service.close()


@pytest.mark.integration
async def test_http_recovery_is_queued_with_original_request_identity(consumption,fresh_database_url,tmp_path,monkeypatch):
    original=await quarantined(consumption)
    monkeypatch.setenv('DATABASE_URL',fresh_database_url)
    monkeypatch.setenv('PAPER_MATCHING_GROUP_ID',consumption.repository.consumer_name)
    app=create_app()
    async with app.router.lifespan_context(app):
        service=app.state.runtime_operations
        service.cache_seconds=0
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
            listed=await client.get('/v1/runtime/consumer-deliveries')
            assert listed.status_code==200 and listed.json()['deliveries'][0]['delivery_id']==original['delivery_id']
            path=f"/v1/runtime/consumer-deliveries/{original['delivery_id']}/replays"
            body={'reason':'controlled HTTP recovery'}
            headers={'Idempotency-Key':'http-runtime-recovery'}
            first=await client.post(path,json=body,headers=headers)
            retry=await client.post(path,json=body,headers=headers)
            assert first.status_code==retry.status_code==202
            request=first.json()['replay']
            assert request['replay_id']==retry.json()['replay']['replay_id'] and request['state']=='QUEUED'
            assert (await client.post(path,json={'reason':'different request'},headers=headers)).status_code==409
            assert (await client.post(path,json={**body,'tenant_id':'another-tenant'},headers=headers)).status_code==422
            assert await consumption.connection.fetchval('select count(*) from core.test_consumer_effects')==0
            queued=(await client.get('/v1/runtime/status')).json()
            assert queued['status']=='not_ready' and queued['queues']['replays']['queued']==1
            assert next(row for row in queued['workers'] if row['component']=='consumer-replay')['required']
            assert (await worker_for(service.recovery(),consumption).run_once())['state']=='SUCCEEDED'
            status=await client.get(f"/v1/runtime/consumer-replays/{request['replay_id']}")
            assert status.json()['replay']['state']=='SUCCEEDED'
            assert 'lease_token' not in status.text and 'raw_value' not in listed.text
            assert (await client.get('/v1/runtime/status')).json()['queues']['consumption']['unresolved_quarantine']==0


@pytest.mark.integration
@pytest.mark.parametrize('fresh_database_url',['0036','0037'],indirect=True)
async def test_database_without_runtime_migration_is_not_ready(fresh_database_url,tmp_path):
    service=operations(fresh_database_url,tmp_path)
    try:
        snapshot=await service.status()
        assert snapshot['status']=='not_ready' and snapshot['queues']['outbox'] is None
        assert next(row for row in snapshot['dependencies'] if row['dependency']=='postgres')['error_class']=='RuntimeSchemaMissing'
    finally:
        await service.close()


@pytest.mark.integration
async def test_standalone_idle_workers_record_their_real_lifecycle(fresh_database_url,tmp_path):
    import asyncpg
    import os
    from pathlib import Path
    import sys
    environment={**os.environ,'DATABASE_URL':fresh_database_url,'MVP_RESEARCH_BACKEND':'postgres',
        'FACTOR_MINING_ENABLED':'1','ARTIFACT_LOCAL_DIR':str(tmp_path),'XUNTRADE_LOAD_LOCAL_CONFIG':'0'}
    for module in ('apps.backtest_service.worker','apps.factor_mining_service.worker','apps.trading_service.replay_market_worker'):
        process=await asyncio.create_subprocess_exec(sys.executable,'-m',module,'--once',env=environment,
            cwd=Path(__file__).resolve().parents[2],stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
        try:
            stdout,stderr=await asyncio.wait_for(process.communicate(),timeout=20)
            assert process.returncode==0,(stdout.decode(),stderr.decode())
        finally:
            if process.returncode is None:
                process.kill();await process.wait()
    connection=await asyncpg.connect(fresh_database_url)
    try:
        rows=await connection.fetch('select component,state,error_class from core.worker_heartbeats')
        assert {row['component'] for row in rows}=={'versioned-backtest','factor-mining','consumer-replay'}
        assert all(row['state']=='STOPPED' and row['error_class'] is None for row in rows)
        assert await connection.fetchval('select count(*) from core.consumer_replay_requests')==0
    finally:
        await connection.close()


@pytest.mark.integration
async def test_readiness_requires_every_fresh_paper_worker_to_match_routing_configuration(fresh_database_url,tmp_path,monkeypatch):
    for key,value in {'TRADING_STATE_BACKEND':'postgres','STRATEGY_STATE_BACKEND':'postgres','PAPER_STRATEGY_ROUTING_ENABLED':'1'}.items():
        monkeypatch.setenv(key,value)
    service=RuntimeOperations(MarketGatewaySettings(database_url=fresh_database_url),
        MvpResearchSettings(backend='postgres',database_url=fresh_database_url,artifact_local_dir=tmp_path),cache_seconds=0)
    service.probes.update(kafka=available,clickhouse=available)
    async def await_state(expected):
        async with asyncio.timeout(8):
            while True:
                status=await service.status()
                paper=next(row for row in status['workers'] if row['component']=='paper-matching')
                if paper['state']==expected and (expected!='READY' or status['status']=='ready'):return status
                await asyncio.sleep(.03)
    try:
        async with AsyncExitStack() as cleanup:
            for component in ('outbox-publisher','versioned-backtest'):
                worker=await cleanup.enter_async_context(WorkerHeartbeat(fresh_database_url,component,interval_seconds=.02))
                worker.mark('READY')
            paper=await cleanup.enter_async_context(WorkerHeartbeat(fresh_database_url,'paper-matching',scope_name=service.consumer_name,
                capabilities={'paper_strategy_routing':False},interval_seconds=.02))
            paper.mark('READY')
            assert (await await_state('CONFIGURATION_MISMATCH'))['status']=='not_ready'
            paper.capabilities={'paper_strategy_routing':True}
            assert (await await_state('READY'))['status']=='ready'
            async with WorkerHeartbeat(fresh_database_url,'paper-matching',scope_name=service.consumer_name,interval_seconds=.02) as older:
                older.mark('READY')
                assert (await await_state('CONFIGURATION_MISMATCH'))['status']=='not_ready'
            assert (await await_state('READY'))['status']=='ready'
    finally:await service.close()


@pytest.mark.integration
async def test_fresh_workers_cannot_hide_a_dead_or_stale_flink_job(fresh_database_url,tmp_path,monkeypatch,flink_rest):
    import time
    monkeypatch.setenv('TRADING_STATE_BACKEND','postgres')
    service=RuntimeOperations(MarketGatewaySettings(database_url=fresh_database_url,market_ingestion_backend='postgres',
        flink_rest_url=flink_rest.url),MvpResearchSettings(backend='postgres',database_url=fresh_database_url,artifact_local_dir=tmp_path),cache_seconds=0)
    service.probes.update(kafka=available,clickhouse=available)
    async def ready():
        async with asyncio.timeout(8):
            while True:
                status=await service.status()
                if status['status']=='ready':return status
                await asyncio.sleep(.02)
    try:
        async with AsyncExitStack() as cleanup:
            for component in ('outbox-publisher','paper-matching','versioned-backtest'):
                worker=await cleanup.enter_async_context(WorkerHeartbeat(fresh_database_url,component,
                    scope_name=service.consumer_name if component=='paper-matching' else '',interval_seconds=.02))
                worker.mark('READY')
            initial=await ready()
            assert 'xuntrade_runtime_flink_checkpoints_completed 2.0' in runtime_metrics(initial).decode()
            flink_rest.jobs[0]['state']='FAILED'
            dead=await service.status()
            assert dead['status']=='not_ready' and all(row['state']=='READY' for row in dead['workers'] if row['required'])
            assert next(row for row in dead['dependencies'] if row['dependency']=='flink')['error_class']=='FlinkJobUnavailable'
            assert 'xuntrade_runtime_flink_checkpoint_age_seconds' not in runtime_metrics(dead).decode()
            flink_rest.jobs[0]['state']='RUNNING'
            completed=flink_rest.checkpoints['latest']['completed']
            completed['latest_ack_timestamp']=int((time.time()-121)*1000)
            stale=await service.status()
            assert stale['status']=='not_ready'
            assert next(row for row in stale['dependencies'] if row['dependency']=='flink')['error_class']=='FlinkCheckpointStale'
            completed['latest_ack_timestamp']=int(time.time()*1000)
            assert (await ready())['status']=='ready'
    finally:await service.close()
