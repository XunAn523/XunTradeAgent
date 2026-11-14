from types import SimpleNamespace
from uuid import uuid4
import pytest,httpx
from tests.integration.test_kafka_dispatch import dispatch_environment
from platforms.shared.adapters.postgres.collection_tasks import CollectionTasks
from platforms.shared.adapters.postgres.runtime_status_repository import RuntimeStatusRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID,PostgresOutboxRepository

pytestmark=pytest.mark.integration

async def test_empty_active_outbox_has_zero_age_even_with_historical_dead(dispatch_environment):
    outbox=PostgresOutboxRepository(dispatch_environment);status=RuntimeStatusRepository(dispatch_environment,'controlled')
    try:
        event=EventEnvelope.create('trading.order.changed.v1',{'controlled':True},dedup_key=str(uuid4()),tenant_id=LOCAL_TENANT_ID)
        await outbox.append(event,aggregate_type='controlled',aggregate_id=str(uuid4()))
        pool=await status.pool()
        await pool.execute("update core.outbox_events set publish_status='DEAD',created_at=clock_timestamp()-interval '90 days' where event_id=$1::uuid",event.event_id)
        snapshot=await status.snapshot()
        assert snapshot['outbox']['dead']==1 and snapshot['outbox']['pending']==0 and snapshot['outbox']['oldest_pending_seconds']==0
        event=EventEnvelope.create('backtest.run.completed.v1',{'controlled':True},dedup_key=str(uuid4()),tenant_id=LOCAL_TENANT_ID)
        await outbox.append(event,aggregate_type='controlled',aggregate_id=str(uuid4()))
        await pool.execute("update core.outbox_events set created_at=clock_timestamp()-interval '10 seconds' where event_id=$1::uuid",event.event_id)
        age=(await status.snapshot())['outbox']['oldest_pending_seconds']
        assert 9<=age<60
    finally:await outbox.close();await status.close()

async def test_recovered_dead_chain_and_freshness_preserve_runtime_http_contract(dispatch_environment):
    from apps.operations_service.bootstrap import RuntimeOperations
    from apps.operations_service.collection_observation import collection_metrics,stored_freshness
    from apps.api.src.main import create_app
    from apps.api.src.dependencies import get_runtime_operations
    repository=CollectionTasks(dispatch_environment);service=RuntimeOperations()
    try:
        identifier=await repository.enqueue('market-detail','controlled','observation-dead',{'kind':'order-book','provider_id':'controlled'})
        grant=await repository.claim(identifier,'market-detail','controlled')
        await repository.finish(identifier,str(grant['lease_token']),completed=False,error='ValueError',detail={'retryable':False})
        redrive=await repository.redrive(identifier,key='observation-recovery',reason='controlled source fixed')
        grant=await repository.claim(str(redrive['new_dispatch_id']),'market-detail','controlled')
        await repository.finish(str(grant['dispatch_id']),str(grant['lease_token']),completed=True)
        snapshot=await service.collection_health()
        source=next(row for row in snapshot['sources'] if row['provider_id']=='controlled')
        assert source['unresolved_dead']==0 and source['recovered_dead_receipts']==1 and source['succeeded']==1
        assert snapshot['freshness']['state']=='KNOWN'
        assert snapshot['projections']['oldest_pending_seconds']==0
        metrics=collection_metrics(snapshot).decode()
        assert 'recovered_dead_receipts' in metrics and 'xuntrade_collection_freshness_known 1.0' in metrics
        app=create_app();app.dependency_overrides[get_runtime_operations]=lambda:service
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://controlled') as client:
            response=await client.get('/v1/runtime/collection-health');response.raise_for_status()
            assert response.json()==snapshot
        # An unavailable fact store has unknown timestamps, never a zero-age fallback.
        bad=SimpleNamespace(**{name:getattr(service.market,name) for name in ('clickhouse_user','clickhouse_password')},clickhouse_url='http://127.0.0.1:1')
        missing=await stored_freshness(bad,limit=1)
        assert missing['state']=='UNAVAILABLE' and missing['items'] is None
    finally:await repository.close();await service.close()
