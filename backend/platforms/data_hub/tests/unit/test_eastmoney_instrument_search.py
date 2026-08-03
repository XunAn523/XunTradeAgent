from __future__ import annotations

import asyncio

from platforms.data_hub.adapters.providers.eastmoney_public.instrument_search import (
    EastMoneyInstrumentSearchClient,
)
from platforms.data_hub.adapters.repositories.postgres.seeded_catalog_repository import (
    SeededInstrumentCatalogRepository,
)
from platforms.data_hub.domain.instrument import AssetClass, Instrument


def test_search_payload_maps_star_market_and_orders_code_prefix_matches_first() -> None:
    instruments = EastMoneyInstrumentSearchClient._parse_payload(
        {
            "QuotationCodeTable": {
                "Data": [
                    {"Code": "600688", "Name": "上海石化", "QuoteID": "1.600688"},
                    {"Code": "688449", "Name": "联芸科技", "QuoteID": "1.688449"},
                    {"Code": "899050", "Name": "北证指数", "QuoteID": "0.899050"},
                ]
            }
        },
        "688",
    )

    assert [item.instrument_id for item in instruments] == [
        "EQUITY:CN.SSE:688449",
        "EQUITY:CN.SSE:600688",
    ]


def test_search_normalizes_exchange_qualified_a_share_symbols() -> None:
    assert EastMoneyInstrumentSearchClient.normalize_query("688449.SH") == "688449"
    assert EastMoneyInstrumentSearchClient.normalize_query("sh688449") == "688449"
    assert EastMoneyInstrumentSearchClient.normalize_query("贵州 茅台") == "贵州 茅台"


def test_seeded_catalog_remembers_live_lookup_for_the_following_kline_request() -> None:
    resolved = Instrument(
        instrument_id="EQUITY:CN.SSE:688449",
        asset_class=AssetClass.EQUITY,
        venue_id="CN.SSE",
        symbol="688449",
        display_name="联芸科技",
        quote_currency="CNY",
        volume_unit="SHARE",
    )

    class SearchClient:
        async def search(self, query: str) -> list[Instrument]:
            assert query == "688449.SH"
            return [resolved]

    catalog = SeededInstrumentCatalogRepository(live_search_client=SearchClient())  # type: ignore[arg-type]

    async def run() -> None:
        instruments = await catalog.search("688449.SH", "eastmoney_public", AssetClass.EQUITY)
        mapping = await catalog.get_mapping(
            "EQUITY:CN.SSE:688449",
            "eastmoney_public",
            catalog._live_effective_from,
        )
        assert instruments == [resolved]
        assert mapping is not None
        assert mapping.provider_symbol == "1.688449"

    asyncio.run(run())
