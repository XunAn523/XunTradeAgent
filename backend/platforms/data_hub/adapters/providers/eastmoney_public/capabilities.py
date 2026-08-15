from __future__ import annotations

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.provider_capability import (
    ProviderCapabilities,
    ProviderStatus,
    QualityTier,
    SourceKind,
)
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


def eastmoney_capabilities() -> ProviderCapabilities:
    return ProviderCapabilities(
        provider_id="eastmoney_public",
        status=ProviderStatus.ENABLED,
        source_kind=SourceKind.CRAWLER_HTTP,
        quality_tier=QualityTier.DISPLAY_ONLY,
        asset_classes=frozenset({AssetClass.EQUITY}),
        native_timeframes=frozenset(
            {
                CanonicalTimeframe.M1,
                CanonicalTimeframe.M5,
                CanonicalTimeframe.M15,
                CanonicalTimeframe.M30,
                CanonicalTimeframe.H1,
                CanonicalTimeframe.D1,
                CanonicalTimeframe.MONTH1,
            }
        ),
        derived_timeframes=frozenset({CanonicalTimeframe.H4}),
        provider_schema_version="eastmoney-kline-v1",
        supports_instrument_search=True,
        supported_data_kinds=frozenset({
            MarketDataKind.BAR,
            MarketDataKind.QUOTE,
            MarketDataKind.ORDER_BOOK,
            MarketDataKind.TICK,
        }),
    )
