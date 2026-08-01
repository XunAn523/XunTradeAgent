from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar


@dataclass(frozen=True, slots=True)
class CachedBars:
    bars: tuple[CanonicalMarketBar, ...]
    fetched_at: datetime
    observed_at: datetime
    provider_latency_ms: int
    created_at: datetime


class MarketCache(Protocol):
    async def get_bars(self, key: str) -> CachedBars | None: ...

    async def set_bars(self, key: str, value: CachedBars, ttl_seconds: int) -> None: ...

    async def set_raw(self, key: str, value: str, ttl_seconds: int) -> None: ...
