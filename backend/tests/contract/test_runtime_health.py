import asyncio
import json

import httpx
import pytest

from apps.api.src.main import create_app
from apps.market_gateway.config import MarketGatewaySettings
from apps.mvp_service.config import MvpResearchSettings
from apps.operations_service.bootstrap import RuntimeOperations


async def test_demo_health_reports_only_enabled_dependencies():
    app=create_app()
    async with app.router.lifespan_context(app):
        called=[]
        async def forbidden():
            called.append(True)
            raise AssertionError('disabled dependencies must not be contacted')
        app.state.runtime_operations.probes={name:forbidden for name in app.state.runtime_operations.required}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
            assert (await client.get('/healthz')).json()=={'status':'ok'}
            ready=await client.get('/readyz')
            assert ready.status_code==200 and ready.json()['mode']=='LOCAL_DEMO'
            assert all(row['state']=='NOT_REQUIRED' for row in ready.json()['dependencies'])
            assert (await client.get('/v1/runtime/consumer-deliveries')).status_code==503
            assert (await client.get('/metrics')).status_code==200
            assert not called


async def test_slow_probe_has_a_bound_and_does_not_block_other_probe_results(tmp_path):
    from dataclasses import replace
    market=MarketGatewaySettings(cache_backend='redis')
    service=RuntimeOperations(market,MvpResearchSettings(artifact_local_dir=tmp_path),cache_seconds=0)
    entered=asyncio.Event()
    async def slow():
        entered.set()
        await asyncio.Future()
    service.probes['redis']=slow
    try:
        async with asyncio.timeout(4):
            result=await service.status()
        assert entered.is_set()
        redis=next(row for row in result['dependencies'] if row['dependency']=='redis')
        assert redis['state']=='UNAVAILABLE' and redis['error_class']=='TimeoutError'
        assert result['status']=='not_ready' and result['queues']['outbox'] is None
    finally:
        await service.close()


async def test_readiness_failures_are_redacted_but_liveness_stays_available(monkeypatch):
    monkeypatch.setenv('DATABASE_URL','postgresql://SECRET_USER:SECRET_PASSWORD@127.0.0.1:1/never_used')
    app=create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
            result=await client.get('/readyz')
            assert result.status_code==503
            assert 'SECRET_USER' not in result.text and 'SECRET_PASSWORD' not in result.text
            assert result.json()['queues']['outbox'] is None
            assert (await client.get('/healthz')).status_code==200


async def test_automatic_routing_flag_cannot_report_ready_with_memory_backends(monkeypatch,tmp_path):
    monkeypatch.setenv('PAPER_STRATEGY_ROUTING_ENABLED','1')
    service=RuntimeOperations(MarketGatewaySettings(),MvpResearchSettings(artifact_local_dir=tmp_path),cache_seconds=0)
    async def available():pass
    service.probes.update({name:available for name in service.probes if name!='postgres'})
    try:
        result=await service.status()
        assert result['status']=='not_ready'
        assert next(row for row in result['dependencies'] if row['dependency']=='postgres')['error_class']=='RuntimeNotEnabled'
        assert next(row for row in result['workers'] if row['component']=='paper-matching')['required']
    finally:
        await service.close()
