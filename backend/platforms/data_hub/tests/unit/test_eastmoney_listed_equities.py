from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, patch

from platforms.data_hub.adapters.providers.eastmoney_public.listed_equities import (
    EastMoneyListedEquitiesClient,
    _MarketList,
)
from platforms.data_hub.adapters.providers.eastmoney_public.endpoints import EastMoneyEndpoint
from platforms.shared.kernel.errors import ProviderUnavailableError


def test_listing_rows_are_normalized_to_canonical_venues() -> None:
    rows = [
        {"f12": "600519", "f14": "贵州茅台"},
        {"f12": "000001", "f14": "平安银行"},
        {"f12": "510300", "f14": "沪深300ETF"},
        {"f12": "899050", "f14": "北证50"},
    ]

    sse = EastMoneyListedEquitiesClient._to_listed_equities(
        rows, _MarketList("CN.SSE", "", ("6",))
    )
    szse = EastMoneyListedEquitiesClient._to_listed_equities(
        rows, _MarketList("CN.SZSE", "", ("0", "3"))
    )
    bse = EastMoneyListedEquitiesClient._to_listed_equities(
        rows, _MarketList("CN.BSE", "", ("4", "8"))
    )

    assert [(item.instrument_id, item.provider_symbol) for item in sse] == [
        ("EQUITY:CN.SSE:600519", "1.600519")
    ]
    assert [(item.instrument_id, item.provider_symbol) for item in szse] == [
        ("EQUITY:CN.SZSE:000001", "0.000001")
    ]
    assert bse == []


def test_listing_page_accepts_object_shaped_diff() -> None:
    rows, total = EastMoneyListedEquitiesClient._parse_page(
        {"data": {"total": 1, "diff": {"0": {"f12": "600519", "f14": "贵州茅台"}}}}
    )

    assert total == 1
    assert rows == [{"f12": "600519", "f14": "贵州茅台"}]


def test_listing_request_retries_one_transient_failure() -> None:
    client = EastMoneyListedEquitiesClient()
    calls = 0

    def fetch_once(_: str, __: int):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ProviderUnavailableError("temporary")
        return {"data": {"total": 1, "diff": [{"f12": "600519", "f14": "贵州茅台"}]}}

    client._fetch_page_sync = fetch_once  # type: ignore[method-assign]
    with patch(
        "platforms.data_hub.adapters.providers.eastmoney_public.listed_equities.asyncio.sleep"
    ):
        payload = asyncio.run(client._fetch_page("m:1+t:2", 1))

    assert calls == 2
    assert payload["data"]["total"] == 1


def test_listing_request_uses_the_next_mirror_after_an_empty_connection() -> None:
    primary = EastMoneyEndpoint("https://primary.example/list")
    fallback = EastMoneyEndpoint("https://fallback.example/list")
    client = EastMoneyListedEquitiesClient((primary, fallback))
    calls: list[EastMoneyEndpoint] = []

    def fetch_endpoint(endpoint: EastMoneyEndpoint, _: str, __: int):
        calls.append(endpoint)
        if endpoint is primary:
            raise ProviderUnavailableError("empty response")
        return {"data": {"total": 1, "diff": [{"f12": "600519", "f14": "贵州茅台"}]}}

    client._fetch_page_from_endpoint = fetch_endpoint  # type: ignore[method-assign]

    payload = client._fetch_page_sync("m:1+t:2", 1)

    assert calls == [primary, fallback]
    assert payload["data"]["total"] == 1


def test_listing_pagination_uses_returned_row_count_not_requested_page_size() -> None:
    client = EastMoneyListedEquitiesClient()
    client._page_size = 500
    calls: list[int] = []

    def rows(start: int) -> list[dict[str, str]]:
        return [
            {"f12": f"{600000 + value:06d}", "f14": f"Stock {value}"}
            for value in range(start, start + 100)
        ]

    async def fetch_page(_: str, page: int) -> dict[str, object]:
        calls.append(page)
        return {"data": {"total": 200, "diff": rows((page - 1) * 100)}}

    client._fetch_page = fetch_page  # type: ignore[method-assign]
    with patch(
        "platforms.data_hub.adapters.providers.eastmoney_public.listed_equities.asyncio.sleep",
        new=AsyncMock(),
    ):
        equities = asyncio.run(client._fetch_market(_MarketList("CN.SSE", "", ("6",))))

    assert calls == [1, 2]
    assert len(equities) == 200
