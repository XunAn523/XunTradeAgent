from __future__ import annotations

import json
from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import patch

import pytest

from platforms.data_hub.adapters.providers.tencent_public.provider import TencentUsPublicProvider
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.kernel.errors import UpstreamSchemaInvalidError


class _Response:
    def __init__(self, payload: dict[str, object]) -> None:
        self._body = json.dumps(payload).encode("utf-8")

    def __enter__(self) -> _Response:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def read(self, _: int) -> bytes:
        return self._body


class _TextResponse:
    def __init__(self, body: str) -> None:
        self._body = body.encode("gbk")

    def __enter__(self) -> _TextResponse:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def read(self, _: int) -> bytes:
        return self._body


def _daily_payload(rows: list[list[str]]) -> dict[str, object]:
    return {"code": 0, "data": {"usAAPL.OQ": {"day": rows}}}


def test_tencent_us_daily_request_uses_qualified_symbol_and_date_range() -> None:
    provider = TencentUsPublicProvider()
    payload = _daily_payload(
        [
            ["2026-08-01", "300", "301", "302", "299", "100"],
            ["2026-08-04", "301", "303", "304", "300", "110"],
            ["2026-08-05", "303", "302", "305", "301", "120"],
        ]
    )
    captured_url = ""

    def fake_urlopen(request: object, timeout: int) -> _Response:
        nonlocal captured_url
        captured_url = request.full_url  # type: ignore[attr-defined]
        assert timeout == 6
        return _Response(payload)

    with patch("platforms.data_hub.adapters.providers.tencent_public.provider.urlopen", fake_urlopen):
        page = provider._fetch_sync("usAAPL.OQ", "day", CanonicalTimeframe.D1, 120)

    assert page.rows == (
        "2026-08-01,300,301,302,299,100,",
        "2026-08-04,301,303,304,300,110,",
        "2026-08-05,303,302,305,301,120,",
    )
    assert "param=usAAPL.OQ,day," in captured_url
    assert ",,," not in captured_url
    assert provider.capabilities().native_timeframes == frozenset({CanonicalTimeframe.D1, CanonicalTimeframe.MONTH1})


def test_tencent_us_provider_rejects_sparse_oldest_latest_fallback() -> None:
    provider = TencentUsPublicProvider()
    payload = _daily_payload(
        [
            ["2011-06-02", "346.220", "346.220", "347.840", "344.530", "16780815"],
            ["2026-08-04", "302.73", "309.38", "310.42", "301.32", "68000969"],
        ]
    )

    with patch(
        "platforms.data_hub.adapters.providers.tencent_public.provider.urlopen",
        return_value=_Response(payload),
    ), pytest.raises(UpstreamSchemaInvalidError, match="too sparse"):
        provider._fetch_sync("usAAPL.OQ", "day", CanonicalTimeframe.D1, 120)


def test_tencent_us_provider_paginates_public_640_row_history_pages() -> None:
    provider = TencentUsPublicProvider()

    def make_rows(start: date, count: int) -> list[list[str]]:
        return [
            [
                (start + timedelta(days=index)).isoformat(),
                "300",
                "301",
                "302",
                "299",
                "100",
            ]
            for index in range(count)
        ]

    # The first page is full, forcing a second, older dated request.  The
    # second short page tells the adapter it has reached source history.
    payloads = iter(
        (
            _daily_payload(make_rows(date(2024, 1, 1), 640)),
            _daily_payload(make_rows(date(2023, 12, 20), 10)),
        )
    )
    calls = 0

    def fake_urlopen(_: object, timeout: int) -> _Response:
        nonlocal calls
        calls += 1
        assert timeout == 6
        return _Response(next(payloads))

    with patch("platforms.data_hub.adapters.providers.tencent_public.provider.urlopen", fake_urlopen):
        page = provider._fetch_sync("usAAPL.OQ", "day", CanonicalTimeframe.D1, 800)

    assert calls == 2
    assert len(page.rows) == 650
    assert page.history_complete is True


def test_tencent_us_watchlist_quote_uses_bare_quote_ticker_and_preserves_mapping() -> None:
    provider = TencentUsPublicProvider()
    captured_url = ""
    payload = (
        'v_usNVDA="200~英伟达~NVDA.OQ~219.22~211.94~216.86~158187403~0~0~220.70~200~0~0~0~0~0~0~0~0~220.75~2000~0~0~0~0~0~0~0~0~~2026-08-05 16:00:01~7.28~3.43~222.22~216.40~USD~158187403~34839418722~0.65~33.57~~44.74~~2.75~50998.66732~53097.27620~Nvidia Corporation";'
    )

    def fake_urlopen(request: object, timeout: int) -> _TextResponse:
        nonlocal captured_url
        captured_url = request.full_url  # type: ignore[attr-defined]
        assert timeout == 6
        return _TextResponse(payload)

    with patch("platforms.data_hub.adapters.providers.tencent_public.provider.urlopen", fake_urlopen):
        quotes = provider._fetch_watchlist_quotes_sync(("usNVDA.OQ",))

    assert "q=usNVDA" in captured_url
    assert len(quotes) == 1
    assert quotes[0].provider_symbol == "usNVDA.OQ"
    assert quotes[0].to_dict()["last"] == "219.22"
    assert quotes[0].to_dict()["change_percent"] == "3.43"
    assert quotes[0].to_dict()["volume"] == "158187403"
    assert quotes[0].to_dict()["turnover"] == "34839418722"


def test_tencent_us_order_book_normalizes_public_top_of_book() -> None:
    provider = TencentUsPublicProvider()
    captured_url = ""
    payload = (
        'v_usNVDA="200~Nvidia~NVDA.OQ~219.22~211.94~216.86~158187403~0~0~'
        '220.70~200~0~0~0~0~0~0~0~0~220.75~2000~0~0~0~0~0~0~0~0~~'
        '2026-08-05 16:00:01";'
    )

    def fake_urlopen(request: object, timeout: int) -> _TextResponse:
        nonlocal captured_url
        captured_url = request.full_url  # type: ignore[attr-defined]
        assert timeout == 6
        return _TextResponse(payload)

    with patch("platforms.data_hub.adapters.providers.tencent_public.provider.urlopen", fake_urlopen):
        page = provider._fetch_order_book_sync("usNVDA.OQ")

    assert "q=usNVDA" in captured_url
    assert MarketDataKind.ORDER_BOOK in provider.capabilities().supported_data_kinds
    assert page.bids[0].price == Decimal("220.70")
    assert page.bids[0].quantity == Decimal("200")
    assert page.asks[0].price == Decimal("220.75")
    assert page.asks[0].quantity == Decimal("2000")
