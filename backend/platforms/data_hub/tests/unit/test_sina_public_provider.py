from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import patch

from platforms.data_hub.adapters.providers.sina_public.provider import SinaPublicProvider
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.adapters.repositories.public_market_catalog_repository import (
    PublicMarketCatalogRepository,
)
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.transformers.delimited_ohlcv_v1 import DelimitedOhlcvV1Transformer


class _TextResponse:
    def __init__(self, body: str) -> None:
        self._body = body.encode("gbk")

    def __enter__(self) -> _TextResponse:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def read(self, _: int) -> bytes:
        return self._body


def test_sina_fx_daily_rows_use_low_high_source_order() -> None:
    provider = SinaPublicProvider()
    # Sina daily payload order is date, open, low, high, close.
    raw = "2026-08-04,157.17000,157.15000,157.95000,157.72000,|2026-08-05,157.76000,157.27000,157.87000,157.74000,"
    with patch.object(provider, "_get_json", return_value=(raw, raw, 12)):
        page = provider._fetch_fx("fx_susdjpy", CanonicalTimeframe.D1, 300)

    assert page.provider_schema_version == "sina-public-kline-v2"
    assert page.rows == (
        "2026-08-04,157.17000,157.72000,157.95000,157.15000,,",
        "2026-08-05,157.76000,157.74000,157.87000,157.27000,,",
    )

    instrument = PublicMarketCatalogRepository._public_matches(
        "USDJPY", "sina_public", AssetClass.FX_SPOT
    )[0]
    mapping = SymbolMapping(
        provider_id="sina_public",
        provider_symbol="fx_susdjpy",
        instrument_id=instrument.instrument_id,
        mapping_version="test-v1",
        effective_from=datetime(2020, 1, 1, tzinfo=timezone.utc),
    )
    bars = DelimitedOhlcvV1Transformer("sina_public", "sina-public-kline-v2").to_canonical(
        page,
        instrument,
        mapping,
        MarketCalendar(calendar_id="FX", apply_china_equity_lunch_break=False),
    )

    assert bars[-1].high == Decimal("157.87")
    assert bars[-1].low == Decimal("157.27")
    assert bars[-1].close == Decimal("157.74")


def test_sina_watchlist_quotes_normalize_fx_and_future_payloads() -> None:
    provider = SinaPublicProvider()
    captured_url = ""
    payload = (
        'var hq_str_fx_susdjpy="16:21:48,157.860000,157.880000,157.740000,3500,157.740000,157.890000,157.540000,157.860000,美元兑日元即期汇率,0.080000,0.120000,0.002219,,163.980000,152.100000,,2026-08-06";\n'
        'var hq_str_nf_RB0="螺纹钢连续,150000,2994.000,3023.000,2990.000,3014.000,3014.000,3015.000,3014.000,3006.000,2985.000,3,745,2308417.000,915819,沪,螺纹钢,2026-08-06,1";'
    )

    def fake_urlopen(request: object, timeout: int) -> _TextResponse:
        nonlocal captured_url
        captured_url = request.full_url  # type: ignore[attr-defined]
        assert timeout == 6
        return _TextResponse(payload)

    with patch("platforms.data_hub.adapters.providers.sina_public.provider.urlopen", fake_urlopen):
        quotes = provider._fetch_watchlist_quotes_sync(("fx_susdjpy", "RB0"))

    assert "fx_susdjpy,nf_RB0" in captured_url
    assert [quote.provider_symbol for quote in quotes] == ["fx_susdjpy", "RB0"]
    assert quotes[0].to_dict()["last"] == "157.860000"
    assert quotes[1].to_dict()["last"] == "3014.000"


def test_sina_order_book_normalizes_fx_and_futures_top_of_book() -> None:
    provider = SinaPublicProvider()
    responses = iter((
        'var hq_str_fx_susdjpy="16:21:48,157.860000,157.880000,157.740000,3500,157.740000";',
        'var hq_str_nf_RB0="螺纹钢连续,150000,2994.000,3023.000,2990.000,3014.000,3014.000,3015.000,3014.000,3006.000,2985.000,3,745";',
    ))

    def fake_urlopen(_: object, timeout: int) -> _TextResponse:
        assert timeout == 6
        return _TextResponse(next(responses))

    with patch("platforms.data_hub.adapters.providers.sina_public.provider.urlopen", fake_urlopen):
        fx = provider._fetch_order_book_sync("fx_susdjpy")
        futures = provider._fetch_order_book_sync("RB0")

    assert MarketDataKind.ORDER_BOOK in provider.capabilities().supported_data_kinds
    assert fx.bids[0].price == Decimal("157.860000")
    assert fx.bids[0].quantity is None
    assert fx.asks[0].price == Decimal("157.880000")
    assert fx.asks[0].quantity is None
    assert futures.bids[0].price == Decimal("3014.000")
    assert futures.bids[0].quantity == Decimal("3")
    assert futures.asks[0].price == Decimal("3015.000")
    assert futures.asks[0].quantity == Decimal("745")
