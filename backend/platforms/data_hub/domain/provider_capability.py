from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


class ProviderStatus(StrEnum):
    ENABLED = "ENABLED"
    RESERVED = "RESERVED"
    DISABLED = "DISABLED"


class SourceKind(StrEnum):
    CRAWLER_HTTP = "CRAWLER_HTTP"
    OFFICIAL_API = "OFFICIAL_API"
    TERMINAL = "TERMINAL"
    REPLAY = "REPLAY"


class QualityTier(StrEnum):
    DISPLAY_ONLY = "DISPLAY_ONLY"
    RESEARCH = "RESEARCH"
    EXECUTION_ELIGIBLE = "EXECUTION_ELIGIBLE"


@dataclass(frozen=True, slots=True)
class ProviderCapabilities:
    provider_id: str
    status: ProviderStatus
    source_kind: SourceKind
    quality_tier: QualityTier
    asset_classes: frozenset[AssetClass]
    native_timeframes: frozenset[CanonicalTimeframe]
    derived_timeframes: frozenset[CanonicalTimeframe]
    provider_schema_version: str
    supports_instrument_search: bool = False
    supports_forming_bar: bool = True
    supported_data_kinds: frozenset[MarketDataKind] = field(
        default_factory=lambda: frozenset({MarketDataKind.BAR})
    )

    def supports_timeframe(self, timeframe: CanonicalTimeframe) -> bool:
        return timeframe in self.native_timeframes or timeframe in self.derived_timeframes

    def supports_data_kind(self, data_kind: MarketDataKind) -> bool:
        return data_kind in self.supported_data_kinds
