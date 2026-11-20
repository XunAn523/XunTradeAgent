import pytest
from platforms.shared.runtime.stack import StackSettings
from platforms.shared.kernel.dispatch import CONTRACTS, dispatch_topics


def unified():
    return {'XUNTRADE_STACK_PROFILE':'unified','EXECUTION_MODE':'disabled',
        **{name:'postgres' for name in ('CATALOG_BACKEND','WATCHLIST_BACKEND','AGENT_RUN_BACKEND','MVP_RESEARCH_BACKEND','STRATEGY_STATE_BACKEND','TRADING_STATE_BACKEND','MARKET_INGESTION_BACKEND')},
        'MARKET_CACHE_BACKEND':'redis','MARKET_FACT_STORE':'clickhouse','TASK_DISPATCH_BACKEND':'kafka',
        'EVENT_PUBLISHING_ENABLED':'1','DATABASE_URL':'postgresql://test@127.0.0.1/test',
        'REDIS_URL':'redis://127.0.0.1/0','REDIS_COORDINATION_URL':'redis://127.0.0.1/1',
        'CLICKHOUSE_URL':'http://127.0.0.1:8123','KAFKA_BOOTSTRAP_SERVERS':'127.0.0.1:9094'}


@pytest.mark.parametrize('name', ['MARKET_CACHE_BACKEND','MARKET_FACT_STORE','TASK_DISPATCH_BACKEND','TRADING_STATE_BACKEND','EVENT_PUBLISHING_ENABLED','KAFKA_BOOTSTRAP_SERVERS','REDIS_COORDINATION_URL'])
def test_unified_rejects_missing_component(name):
    values=unified(); values[name]=''
    with pytest.raises(ValueError,match=name): StackSettings.from_environment(values)


def test_persistence_does_not_enable_execution():
    assert StackSettings.from_environment(unified()).execution_mode=='disabled'
    values=unified(); values['PAPER_STRATEGY_ROUTING_ENABLED']='1'
    with pytest.raises(ValueError,match='EXECUTION_MODE'): StackSettings.from_environment(values)


def test_contracts_cover_every_business_worker_and_unique_retry_dead_topics():
    assert len(dispatch_topics())==len(set(dispatch_topics()))==39
    assert {item.component for item in CONTRACTS.values()}=={'market-collector','agent-analysis','factor-mining','versioned-backtest','consumer-replay','analytics-projection','quant-workflow','factor-proposal','pa-workflow'}


def test_runtime_does_not_infer_paper_from_postgres(monkeypatch):
    for key,value in unified().items(): monkeypatch.setenv(key,value)
    from apps.operations_service.bootstrap import RuntimeOperations
    runtime=RuntimeOperations()
    assert not runtime.paper
    assert all(runtime.required[name] for name in ('postgres','redis','clickhouse','kafka'))


@pytest.mark.parametrize('operation',['submit','cancel'])
async def test_disabled_execution_rejects_commands_before_broker_access(monkeypatch,operation):
    for key,value in unified().items():monkeypatch.setenv(key,value)
    from platforms.trading_hub.application.order_service import TradingOrderService
    from platforms.shared.kernel.errors import TradingOrderValidationError
    service=TradingOrderService(None)
    with pytest.raises(TradingOrderValidationError,match='disabled'):
        if operation=='submit':await service.submit(None)
        else:await service.cancel('controlled','controlled')


async def test_partial_startup_releases_resources(monkeypatch):
    import apps.api.src.main as main
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    market=SimpleNamespace(close=AsyncMock(),collector=SimpleNamespace(start=AsyncMock()))
    operations=SimpleNamespace(close=AsyncMock())
    monkeypatch.setattr(main,'RuntimeOperations',lambda:operations)
    monkeypatch.setattr(main,'build_services',lambda:market)
    def fail(_): raise RuntimeError('controlled startup failure')
    monkeypatch.setattr(main,'build_agent_services',fail)
    app=main.create_app()
    with pytest.raises(RuntimeError,match='controlled'):
        async with app.router.lifespan_context(app): pass
    market.close.assert_awaited_once()
    operations.close.assert_awaited_once()
