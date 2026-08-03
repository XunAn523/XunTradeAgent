from __future__ import annotations

from datetime import datetime, timezone

from platforms.data_hub.adapters.providers.eastmoney_public.instrument_search import (
    EastMoneyInstrumentSearchClient,
)
from platforms.data_hub.domain.instrument import AssetClass, Instrument
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository


class SeededInstrumentCatalogRepository(InstrumentCatalogRepository):
    """Local catalog with volatile direct A-share lookup fallback.

    The two fixtures keep offline development deterministic. A symbol not in
    those fixtures is resolved from EastMoney's public suggestion endpoint and
    retained in-process, so it can immediately be used for a K-line request.
    """

    def __init__(self, live_search_client: EastMoneyInstrumentSearchClient | None = None) -> None:
        self._instruments = {
            "EQUITY:CN.SSE:600519": Instrument(
                instrument_id="EQUITY:CN.SSE:600519",
                asset_class=AssetClass.EQUITY,
                venue_id="CN.SSE",
                symbol="600519",
                display_name="贵州茅台",
                quote_currency="CNY",
                volume_unit="SHARE",
            ),
            "EQUITY:CN.SZSE:000001": Instrument(
                instrument_id="EQUITY:CN.SZSE:000001",
                asset_class=AssetClass.EQUITY,
                venue_id="CN.SZSE",
                symbol="000001",
                display_name="平安银行",
                quote_currency="CNY",
                volume_unit="SHARE",
            ),
        }
        effective_from = datetime(2020, 1, 1, tzinfo=timezone.utc)
        self._mappings = (
            SymbolMapping(
                provider_id="eastmoney_public",
                provider_symbol="1.600519",
                instrument_id="EQUITY:CN.SSE:600519",
                mapping_version="map-2026-08-01-1",
                effective_from=effective_from,
            ),
            SymbolMapping(
                provider_id="eastmoney_public",
                provider_symbol="0.000001",
                instrument_id="EQUITY:CN.SZSE:000001",
                mapping_version="map-2026-08-01-1",
                effective_from=effective_from,
            ),
        )
        self._live_search_client = live_search_client or EastMoneyInstrumentSearchClient()
        self._live_instruments: dict[str, Instrument] = {}
        self._live_mappings: dict[tuple[str, str], SymbolMapping] = {}
        self._live_effective_from = effective_from

    async def search(self, query: str, provider_id: str, asset_class: AssetClass | None = None) -> list[Instrument]:
        needle = query.strip().casefold()
        if not needle:
            return []
        mapped_ids = {mapping.instrument_id for mapping in self._mappings if mapping.provider_id == provider_id}
        known = [
            instrument
            for instrument in self._instruments.values()
            if instrument.instrument_id in mapped_ids
            and (asset_class is None or instrument.asset_class == asset_class)
            and (
                needle in instrument.symbol.casefold()
                or needle in instrument.display_name.casefold()
                or needle in instrument.instrument_id.casefold()
            )
        ]
        if known or provider_id != "eastmoney_public" or asset_class not in (None, AssetClass.EQUITY):
            return known
        live = await self._live_search_client.search(query)
        self._remember_live_instruments(live, provider_id)
        return live

    async def get(self, instrument_id: str) -> Instrument | None:
        return self._live_instruments.get(instrument_id) or self._instruments.get(instrument_id)

    async def get_mapping(self, instrument_id: str, provider_id: str, as_of: datetime) -> SymbolMapping | None:
        for mapping in self._mappings:
            if (
                mapping.instrument_id == instrument_id
                and mapping.provider_id == provider_id
                and mapping.is_effective_at(as_of)
            ):
                return mapping
        live = self._live_mappings.get((provider_id, instrument_id))
        return live if live is not None and live.is_effective_at(as_of) else None

    def _remember_live_instruments(
        self, instruments: list[Instrument], provider_id: str
    ) -> None:
        for instrument in instruments:
            self._live_instruments[instrument.instrument_id] = instrument
            provider_symbol = (
                f"1.{instrument.symbol}"
                if instrument.venue_id == "CN.SSE"
                else f"0.{instrument.symbol}"
            )
            self._live_mappings[(provider_id, instrument.instrument_id)] = SymbolMapping(
                provider_id=provider_id,
                provider_symbol=provider_symbol,
                instrument_id=instrument.instrument_id,
                mapping_version="eastmoney-live-search-v1",
                effective_from=self._live_effective_from,
            )
