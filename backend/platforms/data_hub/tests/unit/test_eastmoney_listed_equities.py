from __future__ import annotations

import asyncio
from unittest.mock import patch

from platforms.data_hub.adapters.providers.eastmoney_public.listed_equities import (
    EastMoneyListedEquitiesClient,
    _MarketList,
)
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
