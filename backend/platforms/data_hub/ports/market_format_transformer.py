from __future__ import annotations

from typing import Protocol

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar
from platforms.data_hub.domain.instrument import Instrument
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.ports.market_data_provider import ProviderBarPage


class ProviderPayloadTransformer(Protocol):
    """Metadata contract shared by every provider-payload converter."""

    provider_id: str
    transformer_version: str
    data_kind: MarketDataKind


class MarketFormatTransformer(ProviderPayloadTransformer, Protocol):
    """Converter contract for canonical K-line bars.

    Future quote, tick, order-book, fundamental, and trading-spec converters
    share ``ProviderPayloadTransformer`` but expose their own canonical output
    methods. This prevents a new asset class from changing the K-line API.
    """

    def to_canonical(
        self,
        page: ProviderBarPage,
        instrument: Instrument,
        mapping: SymbolMapping,
        calendar: MarketCalendar,
    ) -> list[CanonicalMarketBar]: ...
