from __future__ import annotations

from datetime import datetime, timezone

import pytest

from platforms.data_hub.adapters.repositories.postgres.seeded_catalog_repository import (
    SeededInstrumentCatalogRepository,
)
from platforms.data_hub.adapters.repositories.public_market_catalog_repository import (
    PublicMarketCatalogRepository,
)
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.market_data_provider import ProviderBarPage
from platforms.data_hub.transformers.delimited_ohlcv_v1 import DelimitedOhlcvV1Transformer


@pytest.mark.asyncio
async def test_public_catalog_generates_non_persistent_provider_mappings() -> None:
    catalog = PublicMarketCatalogRepository(SeededInstrumentCatalogRepository())

    us = await catalog.search("AAPL", "tencent_us_public", AssetClass.EQUITY)
    fx = await catalog.search("USDJPY", "sina_public", AssetClass.FX_SPOT)
    future = await catalog.search("RB0", "sina_public", AssetClass.FUTURE)

    assert us[0].instrument_id == "EQUITY:US.NASDAQ:AAPL"
    assert fx[0].instrument_id == "FX_SPOT:OTC.FX:USDJPY"
    assert future[0].instrument_id == "FUTURE:CN.SHF:RB0"
    assert (await catalog.get_mapping(us[0].instrument_id, "tencent_us_public", datetime.now(timezone.utc))).provider_symbol == "usAAPL.OQ"
    assert (await catalog.get_mapping(fx[0].instrument_id, "sina_public", datetime.now(timezone.utc))).provider_symbol == "fx_susdjpy"


def test_public_delimited_transformer_preserves_missing_fx_volume() -> None:
    instrument = PublicMarketCatalogRepository._public_matches("USDJPY", "sina_public", AssetClass.FX_SPOT)[0]
    mapping = SymbolMapping(
        provider_id="sina_public",
        provider_symbol="fx_susdjpy",
        instrument_id=instrument.instrument_id,
        mapping_version="test-v1",
        effective_from=datetime(2020, 1, 1, tzinfo=timezone.utc),
    )
    page = ProviderBarPage(
        provider_id="sina_public",
        provider_schema_version="sina-public-kline-v1",
        canonical_timeframe=CanonicalTimeframe.M5,
        rows=("2026-08-05 15:00,157.4,157.5,157.6,157.3,,",),
        fetched_at=datetime.now(timezone.utc),
        observed_at=datetime.now(timezone.utc),
        provider_latency_ms=10,
        raw_response="[]",
    )
    calendar = MarketCalendar(calendar_id="FX", apply_china_equity_lunch_break=False)
    transformer = DelimitedOhlcvV1Transformer("sina_public", "sina-public-kline-v1")

    bars = transformer.to_canonical(page, instrument, mapping, calendar)

    assert bars[0].volume is None
    assert bars[0].turnover is None
    assert bars[0].close == 157.5
