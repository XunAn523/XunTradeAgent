from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from platforms.data_hub.domain.timeframe import CanonicalTimeframe


class Adjustment(StrEnum):
    NONE = "NONE"
    FORWARD = "FORWARD"
    BACKWARD = "BACKWARD"


class CachePolicy(StrEnum):
    CACHE_FIRST = "CACHE_FIRST"
    REFRESH = "REFRESH"
    CACHE_ONLY = "CACHE_ONLY"


@dataclass(frozen=True, slots=True)
class BarQuery:
    provider_id: str
    instrument_id: str
    timeframe: CanonicalTimeframe
    adjustment: Adjustment = Adjustment.NONE
    limit: int = 300
    include_forming: bool = False
    cache_policy: CachePolicy = CachePolicy.CACHE_FIRST

    def __post_init__(self) -> None:
        if not 1 <= self.limit <= 500:
            raise ValueError("limit must be between 1 and 500")

    @property
    def range_bucket(self) -> str:
        return "latest-120" if self.limit <= 120 else "latest-300"
