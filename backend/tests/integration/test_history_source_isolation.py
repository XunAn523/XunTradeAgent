"""Source and revision identity against a dedicated ClickHouse service."""
from dataclasses import replace
from decimal import Decimal
from datetime import timedelta,timezone
import os
from urllib.parse import urlparse
from uuid import uuid4

import pytest

from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


@pytest.mark.integration
async def test_history_keeps_source_revision_and_nullable_values() -> None:
    url = os.getenv("XUNTRADE_TEST_CLICKHOUSE_URL", "")
    if not url:
        pytest.skip("An isolated ClickHouse service is required")
    parsed = urlparse(url)
    assert parsed.hostname in {"127.0.0.1", "localhost"} and parsed.port == 18123
    pytest.importorskip("clickhouse_connect")
    store = ClickHouseMarketFactStore(url, "default", "test-only")
    from apps.market_gateway.config import MarketGatewaySettings
    from apps.mvp_service.config import MvpResearchSettings
    from apps.operations_service.bootstrap import RuntimeOperations
    health=RuntimeOperations(MarketGatewaySettings(market_fact_store='clickhouse',clickhouse_url=url,
        clickhouse_user='default',clickhouse_password='test-only'),MvpResearchSettings())
    try:
        assert (await health._probe('clickhouse'))['state']=='UP'
    finally:
        await health.close()
    instrument = "EQUITY:TEST:" + uuid4().hex
    bars = AnalysisInputGateway._builtin_replay_bars(instrument, CanonicalTimeframe.D1, 3)
    a = tuple(replace(bar, source=replace(bar.source, provider_id="source_a"), volume=None) for bar in bars)
    b = tuple(replace(bar, source=replace(bar.source, provider_id="source_b"), revision=9, close=Decimal("999")) for bar in bars)
    revised = replace(a[1], revision=2, close=Decimal("800"))
    await store.append_bar_revisions(asset_class=AssetClass.EQUITY, bars=a + b + (revised,))
    # Redelivery must neither duplicate time points nor blend nullable fields.
    await store.append_bar_revisions(asset_class=AssetClass.EQUITY, bars=(revised,))
    scope = dict(instrument_id=instrument, timeframe="1d", limit=3)
    read_a = await store.read_closed_bars(provider_id="source_a", **scope)
    read_b = await store.read_closed_bars(provider_id="source_b", **scope)
    assert [bar.revision for bar in read_a.bars] == [1, 2, 1]
    assert [bar.close for bar in read_b.bars] == [Decimal("999")] * 3
    assert all(bar.volume is None for bar in read_a.bars)
    assert all(bar.source.provider_id == "source_a" for bar in read_a.bars)
    exact = await store.read_closed_bars(
        provider_id="source_a", revision=1, start_at=a[1].open_time,
        end_at=a[1].open_time, **scope,
    )
    assert len(exact.bars) == 1 and exact.bars[0].close == a[1].close
    missing = await store.read_closed_bars(provider_id="source_a", revision=8, **scope)
    assert not missing.bars
    assert list(read_a.high_watermark.values()) == [1, 2, 1]
    await store.close()


@pytest.mark.integration
async def test_millisecond_facts_keep_exact_microsecond_query_boundaries():
    url=os.getenv('XUNTRADE_TEST_CLICKHOUSE_URL','')
    if not url:pytest.skip('An isolated ClickHouse service is required')
    assert url=='http://127.0.0.1:18123'
    pytest.importorskip('clickhouse_connect')
    instrument='EQUITY:TEST:'+uuid4().hex
    base=AnalysisInputGateway._builtin_replay_bars(instrument,CanonicalTimeframe.D1,1)[0]
    bars=tuple(replace(base,open_time=base.open_time+timedelta(microseconds=value)) for value in (123000,124000,125000))
    store=ClickHouseMarketFactStore(url,'default','test-only')
    try:
        await store.append_bar_revisions(asset_class=AssetClass.EQUITY,bars=bars)
        scope={'provider_id':base.source.provider_id,'instrument_id':instrument,'timeframe':'1d','limit':10}
        following=await store.read_closed_bars(**scope,start_at=bars[0].open_time+timedelta(microseconds=1))
        assert [row.open_time for row in following.bars]==[bar.open_time for bar in bars[1:]]
        preceding=await store.read_closed_bars(**scope,end_at=bars[1].open_time-timedelta(microseconds=1))
        assert [row.open_time for row in preceding.bars]==[bars[0].open_time]
        between=await store.read_closed_bars(**scope,start_at=bars[0].open_time+timedelta(microseconds=1),
            end_at=bars[1].open_time-timedelta(microseconds=1))
        assert not between.bars
        for offset in (0,8):
            instant=bars[1].open_time.astimezone(timezone(timedelta(hours=offset)))
            exact=await store.read_closed_bars(**scope,start_at=instant,end_at=instant)
            assert [row.open_time for row in exact.bars]==[bars[1].open_time]
    finally:await store.close()
