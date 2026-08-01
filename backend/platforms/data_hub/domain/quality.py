from __future__ import annotations

from enum import StrEnum


class CacheStatus(StrEnum):
    FRESH = "FRESH"
    STALE = "STALE"
    STALE_REVALIDATING = "STALE_REVALIDATING"
    MISS = "MISS"


class QualityStatus(StrEnum):
    AVAILABLE = "AVAILABLE"
    PRELIMINARY = "PRELIMINARY"
    STALE = "STALE"


class Freshness(StrEnum):
    FRESH = "FRESH"
    STALE = "STALE"
