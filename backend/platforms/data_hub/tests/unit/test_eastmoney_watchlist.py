from __future__ import annotations

import asyncio

from platforms.data_hub.adapters.providers.eastmoney_public.client import (
    EastMoneyHttpClient,
    EastMoneyHttpResponse,
)
from platforms.data_hub.adapters.providers.eastmoney_public.watchlist import EastMoneyWatchlistClient
from platforms.data_hub.adapters.providers.eastmoney_public.provider import EastMoneyProvider
from platforms.data_hub.factories.timeframe_mapping_factory import TimeframeMappingFactory
from platforms.data_hub.ports.market_data_provider import ProviderOrderBookRequest


def test_watchlist_quote_parser_keeps_requested_order_and_normalizes_display_fields() -> None:
    quotes = EastMoneyWatchlistClient._parse_payload(
        {
            "data": {
                "diff": [
                    {
                        "f2": 48.96,
                        "f3": -6.65,
                        "f4": -3.49,
                        "f5": 80144,
                        "f6": 400138445,
                        "f8": 2.73,
                        "f12": "688449",
                        "f13": 1,
                        "f14": "联芸科技",
                        "f18": 52.45,
                    },
                    {
                        "f2": 11.57,
                        "f3": -0.52,
                        "f4": -0.06,
                        "f5": 782658,
                        "f6": 906610397.3,
                        "f8": 0.4,
                        "f12": "000001",
                        "f13": 0,
                        "f14": "平安银行",
                        "f18": 11.63,
                    },
                ]
            }
        },
        ("0.000001", "1.688449"),
    )

    assert [quote.instrument_id for quote in quotes] == [
        "EQUITY:CN.SZSE:000001",
        "EQUITY:CN.SSE:688449",
    ]
    assert quotes[0].to_dict()["turnover"] == "906610397.3"
    assert quotes[1].to_dict()["change_percent"] == "-6.65"


def test_eastmoney_order_book_parser_normalizes_five_public_levels() -> None:
    data = {
        "f39": 1308.60, "f40": 12,
        "f37": 1308.61, "f38": 18,
        "f35": 1308.62, "f36": 23,
        "f33": 1308.63, "f34": 31,
        "f31": 1308.64, "f32": 44,
        "f11": 1308.55, "f12": 16,
        "f13": 1308.54, "f14": 22,
        "f15": 1308.53, "f16": 29,
        "f17": 1308.52, "f18": 35,
        "f19": 1308.51, "f20": 48,
    }

    asks = EastMoneyProvider._depth_levels(
        data,
        ((1, 39, 40), (2, 37, 38), (3, 35, 36), (4, 33, 34), (5, 31, 32)),
    )
    bids = EastMoneyProvider._depth_levels(
        data,
        ((1, 11, 12), (2, 13, 14), (3, 15, 16), (4, 17, 18), (5, 19, 20)),
    )

    assert [level.level for level in asks] == [1, 2, 3, 4, 5]
    assert [str(level.price) for level in bids] == ["1308.55", "1308.54", "1308.53", "1308.52", "1308.51"]
    assert [str(level.quantity) for level in asks] == ["12", "18", "23", "31", "44"]


def test_eastmoney_order_book_request_uses_public_detail_profile_that_returns_l1_levels() -> None:
    class CapturingOrderBookClient:
        params: dict[str, str] | None = None

        async def fetch_stock_detail(self, params: dict[str, str]) -> EastMoneyHttpResponse:
            self.params = params
            return EastMoneyHttpResponse(
                {
                    "data": {
                        "f39": 1308.60,
                        "f40": 12,
                        "f11": 1308.55,
                        "f12": 16,
                    }
                },
                "{}",
                8,
            )

    detail_client = CapturingOrderBookClient()
    provider = EastMoneyProvider(
        EastMoneyHttpClient(),
        TimeframeMappingFactory(),
        order_book_client=detail_client,  # type: ignore[arg-type]
    )

    page = asyncio.run(
        provider.fetch_order_book(ProviderOrderBookRequest(provider_symbol="1.600519"))
    )

    assert detail_client.params is not None
    assert "f531" in detail_client.params["fields"].split(",")
    assert detail_client.params["wbp2u"] == "|0|0|0|web"
    assert detail_client.params["dect"] == "1"
    assert str(page.asks[0].price) == "1308.6"
    assert str(page.bids[0].price) == "1308.55"
