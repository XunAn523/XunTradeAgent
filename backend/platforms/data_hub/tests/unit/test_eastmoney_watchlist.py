from __future__ import annotations

from platforms.data_hub.adapters.providers.eastmoney_public.watchlist import EastMoneyWatchlistClient
from platforms.data_hub.adapters.providers.eastmoney_public.provider import EastMoneyProvider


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
        "f27": 1308.60, "f28": 12,
        "f25": 1308.61, "f26": 18,
        "f23": 1308.62, "f24": 23,
        "f21": 1308.63, "f22": 31,
        "f19": 1308.64, "f20": 44,
        "f39": 1308.55, "f40": 16,
        "f37": 1308.54, "f38": 22,
        "f35": 1308.53, "f36": 29,
        "f33": 1308.52, "f34": 35,
        "f31": 1308.51, "f32": 48,
    }

    asks = EastMoneyProvider._depth_levels(
        data,
        ((1, 27, 28), (2, 25, 26), (3, 23, 24), (4, 21, 22), (5, 19, 20)),
    )
    bids = EastMoneyProvider._depth_levels(
        data,
        ((1, 39, 40), (2, 37, 38), (3, 35, 36), (4, 33, 34), (5, 31, 32)),
    )

    assert [level.level for level in asks] == [1, 2, 3, 4, 5]
    assert [str(level.price) for level in bids] == ["1308.55", "1308.54", "1308.53", "1308.52", "1308.51"]
    assert [str(level.quantity) for level in asks] == ["12", "18", "23", "31", "44"]
