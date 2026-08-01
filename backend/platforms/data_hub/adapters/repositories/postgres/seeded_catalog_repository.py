from __future__ import annotations

from datetime import datetime, timezone

from platforms.data_hub.domain.instrument import AssetClass, Instrument
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository


class SeededInstrumentCatalogRepository(InstrumentCatalogRepository):
    """Local development catalog; production wiring is replaced by the PostgreSQL adapter."""

    def __init__(self) -> None:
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

    async def search(self, query: str, provider_id: str, asset_class: AssetClass | None = None) -> list[Instrument]:
        needle = query.strip().casefold()
        if not needle:
            return []
        mapped_ids = {mapping.instrument_id for mapping in self._mappings if mapping.provider_id == provider_id}
        return [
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

    async def get(self, instrument_id: str) -> Instrument | None:
        return self._instruments.get(instrument_id)

    async def get_mapping(self, instrument_id: str, provider_id: str, as_of: datetime) -> SymbolMapping | None:
        for mapping in self._mappings:
            if (
                mapping.instrument_id == instrument_id
                and mapping.provider_id == provider_id
                and mapping.is_effective_at(as_of)
            ):
                return mapping
        return None
