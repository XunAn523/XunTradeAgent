import pytest
import httpx
from tests.integration.test_kafka_dispatch import dispatch_environment

pytestmark=pytest.mark.integration

async def test_unified_runtime_preserves_existing_frontend_queue_contract(dispatch_environment):
    from apps.api.src.main import create_app
    from apps.api.src.dependencies import get_runtime_operations
    from apps.operations_service.bootstrap import RuntimeOperations
    from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
    from apps.operations_service.metrics import runtime_metrics
    repository=DispatchRepository(dispatch_environment)
    await repository.enqueue('market-interactive','controlled','runtime-contract',{'synthetic':True})
    async def available():return None
    async def kafka():
        return [{'component':component,'topic':topic,'lag_records':0,'state':'KNOWN','partitions':[]}
            for component,topic in [('flink-normalizer','market.raw.normalized.v1'),('market-collector','market.collect.interactive.v1'),('market-collector','market.collect.background.v1')]]
    service=RuntimeOperations(probes={name:available for name in ('postgres','redis','clickhouse','kafka','flink','artifacts')},cache_seconds=1)
    service.probes['kafka']=kafka
    app=create_app();app.dependency_overrides[get_runtime_operations]=lambda:service
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://controlled') as client:
            response=await client.get('/v1/runtime/status');response.raise_for_status();body=response.json()
        assert set(body['queues'])=={'outbox','consumption','replays','strategies'}
        assert all(queue is None or all(value is None or isinstance(value,(int,float,str)) for value in queue.values()) for queue in body['queues'].values())
        assert any(row['kind']=='market-interactive' and row['tasks']==1 for row in body['dispatch'])
        assert [row['component'] for row in body['streams']]==['flink-normalizer']
        assert len(body['task_streams'])==2
        metrics=runtime_metrics(body).decode()
        assert 'topic="market.collect.interactive.v1"' in metrics and 'topic="market.collect.background.v1"' in metrics
    finally:await service.close();await repository.close()
