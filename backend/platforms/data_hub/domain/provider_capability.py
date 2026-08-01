from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from platforms.data_hub.domain.instrument import AssetClass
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

    def supports_timeframe(self, timeframe: CanonicalTimeframe) -> bool:
        return timeframe in self.native_timeframes or timeframe in self.derived_timeframes
