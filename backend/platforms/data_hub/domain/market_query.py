from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from platforms.data_hub.domain.timeframe import CanonicalTimeframe


# The market canvas requests the widest bounded history window.  The bound
# protects public-web providers and browser payloads while still being large
# enough to contain every currently exposed history page from the MVP sources.
MAX_BAR_QUERY_LIMIT = 50_000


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
    limit: int = MAX_BAR_QUERY_LIMIT
    include_forming: bool = False
    cache_policy: CachePolicy = CachePolicy.CACHE_FIRST

    def __post_init__(self) -> None:
        if not 1 <= self.limit <= MAX_BAR_QUERY_LIMIT:
            raise ValueError(f"limit must be between 1 and {MAX_BAR_QUERY_LIMIT}")

    @property
    def range_bucket(self) -> str:
        # A cache entry must never satisfy a wider request with a previously
        # cached narrower window.  Exact buckets make the requested history
        # scope part of the cache contract.
        return f"latest-{self.limit}"
