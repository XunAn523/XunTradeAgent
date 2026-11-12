import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest

from tests.stack_runtime import owned_stack
from platforms.shared.adapters.cache import CacheUnavailable,RedisJsonCache

pytestmark=pytest.mark.integration


@pytest.fixture
def cache_environment(monkeypatch):
    lab=owned_stack()
    monkeypatch.setenv('XUNTRADE_STACK_PROFILE','unified')
    monkeypatch.setenv('REDIS_URL',f'redis://127.0.0.1:{lab["ports"]["redis"]}/0')
    monkeypatch.setenv('REDIS_COORDINATION_URL',f'redis://127.0.0.1:{lab["ports"]["coordination"]}/0')
    return lab


async def test_cross_instance_scope_expiry_and_redis_failure(cache_environment):
    import os
    namespace='acceptance-'+uuid.uuid4().hex
    a=RedisJsonCache(os.environ['REDIS_URL'],namespace)
    b=RedisJsonCache(os.environ['REDIS_URL'],namespace)
    identity={'tenant':'a','snapshot':'fixed-r1','source':'synthetic'}
    try:
        await a.set(identity,{'value':'123.00000001'},.12)
        assert await b.get(identity)=={'value':'123.00000001'}
        assert await b.get({**identity,'tenant':'b'}) is None
        assert await b.get({**identity,'snapshot':'fixed-r2'}) is None
        await asyncio.sleep(.15)
        assert await b.get(identity) is None
        with pytest.raises(ValueError):await a.set(identity,{'invalid':float('nan')},1)
        unavailable=RedisJsonCache('redis://127.0.0.1:1/0',namespace)
        try:
            with pytest.raises(CacheUnavailable):await unavailable.get(identity)
        finally:await unavailable.close()
    finally:
        await a.client.delete(a.key(identity))
        await a.close();await b.close()


async def test_snapshot_recovered_by_second_api_and_tamper_rejected(cache_environment):
    from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway,AnalysisInputRequest
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    from platforms.shared.kernel.errors import AgentSnapshotHashMismatchError
    a,b=AnalysisInputGateway(None),AnalysisInputGateway(None)
    try:
        snapshot=await a.resolve(AnalysisInputRequest('parquet_replay','EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,60))
        recovered=await b.get(snapshot.snapshot_id)
        assert recovered==snapshot and not a._snapshots and not b._snapshots
        identity={'snapshot_id':snapshot.snapshot_id,'namespace':'agent'}
        raw=await a._snapshot_cache.get(identity)
        raw['bars'][0]['close']='999999'
        await a._snapshot_cache.set(identity,raw,10)
        with pytest.raises(AgentSnapshotHashMismatchError):await b.get(snapshot.snapshot_id)
    finally:
        if 'snapshot' in locals():await a._snapshot_cache.client.delete(a._snapshot_cache.key(identity))
        await a.close();await b.close()


async def test_watchlist_quote_shared_without_second_upstream_fetch(cache_environment):
    from platforms.data_hub.application.manage_watchlist import ManageWatchlist
    from platforms.data_hub.domain.watchlist_quote import WatchlistQuote
    from datetime import datetime,timezone
    symbol='acceptance-'+uuid.uuid4().hex
    a,b=ManageWatchlist(None,None,None),ManageWatchlist(None,None,None)
    try:
        await a._redis_quotes.set(('synthetic',symbol),{'quote':{'last_price':'101.12345678'},'fetched_at':datetime.now(timezone.utc).timestamp()},10)
        assert await b._fresh_quotes('synthetic',(symbol,))=={('synthetic',symbol):{'last_price':'101.12345678'}}
        assert not a._quote_cache and not b._quote_cache
    finally:
        await a._redis_quotes.client.delete(a._redis_quotes.key(('synthetic',symbol)))
        await a.close();await b.close()


async def test_search_shared_and_indicator_vector_identity(cache_environment,monkeypatch):
    from platforms.data_hub.adapters.providers.eastmoney_public.instrument_search import EastMoneyInstrumentSearchClient
    from platforms.data_hub.domain.instrument import Instrument,AssetClass
    from platforms.shared.adapters.indicator_cache import IndicatorVectorCache
    query='acceptance-'+uuid.uuid4().hex
    instrument=Instrument('EQUITY:CN.SSE:600519',AssetClass.EQUITY,'CN.SSE','600519','synthetic','CNY','SHARE')
    a,b=EastMoneyInstrumentSearchClient(),EastMoneyInstrumentSearchClient()
    calls=[]
    monkeypatch.setattr(a,'_fetch_sync',lambda value:(calls.append(value) or [instrument]))
    monkeypatch.setattr(b,'_fetch_sync',lambda value:pytest.fail('Second API must reuse Redis'))
    try:
        assert await a.search(query)==[instrument]
        assert await b.search(query)==[instrument] and len(calls)==1
        x=IndicatorVectorCache(({'close':'1','source':query},))
        y=IndicatorVectorCache(({'close':'2','source':query},))
        await asyncio.to_thread(x.set,('ema',1),[1.0])
        assert await asyncio.to_thread(x.get,('ema',1))==[1.0]
        assert await asyncio.to_thread(y.get,('ema',1)) is None
    finally:
        await a._redis_cache.client.delete(a._redis_cache.key({'query':query,'source':'eastmoney_public','schema':'suggest-v1'}))
        if 'x' in locals():await a._redis_cache.client.delete(x.key(('ema',1)))
        await a.close();await b.close()


async def test_runtime_observation_shared_across_api_instances(cache_environment,fresh_database_url,monkeypatch):
    from tests.test_unified_stack import unified
    from apps.operations_service.bootstrap import RuntimeOperations
    import os
    redis_url=os.environ['REDIS_URL'];coord=os.environ['REDIS_COORDINATION_URL']
    for key,value in unified().items():monkeypatch.setenv(key,value)
    monkeypatch.setenv('DATABASE_URL',fresh_database_url)
    monkeypatch.setenv('REDIS_URL',redis_url);monkeypatch.setenv('REDIS_COORDINATION_URL',coord)
    probes={name:AsyncMock(return_value=None) for name in ('postgres','redis','clickhouse','kafka','flink','artifacts')}
    a,b=RuntimeOperations(probes=probes),RuntimeOperations(probes=probes)
    try:
        first=await a.status()
        calls=sum(probe.await_count for probe in probes.values())
        assert first==await b.status()
        assert sum(probe.await_count for probe in probes.values())==calls
        assert a._cached is None and b._cached is None
    finally:
        await a.close();await b.close()
