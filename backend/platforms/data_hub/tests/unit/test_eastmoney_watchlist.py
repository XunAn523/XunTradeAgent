from __future__ import annotations

from platforms.data_hub.adapters.providers.eastmoney_public.watchlist import EastMoneyWatchlistClient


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
