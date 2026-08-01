from __future__ import annotations

from typing import Protocol

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar
from platforms.data_hub.domain.instrument import Instrument
from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.ports.market_data_provider import ProviderBarPage


class MarketFormatTransformer(Protocol):
    provider_id: str
    transformer_version: str

    def to_canonical(
        self,
        page: ProviderBarPage,
        instrument: Instrument,
        mapping: SymbolMapping,
        calendar: MarketCalendar,
    ) -> list[CanonicalMarketBar]: ...
