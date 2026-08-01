from __future__ import annotations

from datetime import datetime
from typing import Protocol

from platforms.data_hub.domain.instrument import AssetClass, Instrument
from platforms.data_hub.domain.symbol_mapping import SymbolMapping


class InstrumentCatalogRepository(Protocol):
    async def search(self, query: str, provider_id: str, asset_class: AssetClass | None = None) -> list[Instrument]: ...

    async def get(self, instrument_id: str) -> Instrument | None: ...

    async def get_mapping(self, instrument_id: str, provider_id: str, as_of: datetime) -> SymbolMapping | None: ...
