from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from platforms.data_hub.domain.quality import CacheStatus, Freshness, QualityStatus
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


@dataclass(frozen=True, slots=True)
class BarSource:
    provider_id: str
    provider_schema_version: str
    mapping_version: str
    transformer_version: str


@dataclass(frozen=True, slots=True)
class CanonicalMarketBar:
    instrument_id: str
    timeframe: CanonicalTimeframe
    open_time: datetime
    close_time: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal | None
    turnover: Decimal | None
    price_currency: str
    price_basis: str
    volume_unit: str
    is_closed: bool
    source: BarSource
    revision: int = 1
    quality_status: QualityStatus = QualityStatus.AVAILABLE
    derived_from_timeframe: CanonicalTimeframe | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "instrument_id": self.instrument_id,
            "timeframe": self.timeframe.value,
            "open_time": self.open_time.isoformat(),
            "close_time": self.close_time.isoformat(),
            "open": str(self.open),
            "high": str(self.high),
            "low": str(self.low),
            "close": str(self.close),
            "volume": str(self.volume) if self.volume is not None else None,
            "turnover": str(self.turnover) if self.turnover is not None else None,
            "price_currency": self.price_currency,
            "price_basis": self.price_basis,
            "volume_unit": self.volume_unit,
            "is_closed": self.is_closed,
            "revision": self.revision,
            "quality_status": self.quality_status.value,
            "derived_from_timeframe": self.derived_from_timeframe.value if self.derived_from_timeframe else None,
            "source": {
                "provider_id": self.source.provider_id,
                "provider_schema_version": self.source.provider_schema_version,
                "mapping_version": self.source.mapping_version,
                "transformer_version": self.source.transformer_version,
            },
        }


@dataclass(frozen=True, slots=True)
class BarQueryResult:
    bars: tuple[CanonicalMarketBar, ...]
    cache_status: CacheStatus
    freshness: Freshness
    fetched_at: datetime
    observed_at: datetime
    stale_age_ms: int
    provider_latency_ms: int
    history_complete: bool = False

    def to_dict(self) -> dict[str, object]:
        provider_id = self.bars[-1].source.provider_id if self.bars else None
        return {
            "bars": [bar.to_dict() for bar in self.bars],
            "provider_id": provider_id,
            "cache_status": self.cache_status.value,
            "freshness": self.freshness.value,
            "fetched_at": self.fetched_at.isoformat(),
            "observed_at": self.observed_at.isoformat(),
            "stale_age_ms": self.stale_age_ms,
            "provider_latency_ms": self.provider_latency_ms,
            "history_complete": self.history_complete,
            "history_row_count": len(self.bars),
        }
