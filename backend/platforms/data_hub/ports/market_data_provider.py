from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from platforms.data_hub.domain.market_query import Adjustment
from platforms.data_hub.domain.provider_capability import ProviderCapabilities
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


@dataclass(frozen=True, slots=True)
class ProviderBarRequest:
    provider_symbol: str
    timeframe: CanonicalTimeframe
    adjustment: Adjustment
    limit: int


@dataclass(frozen=True, slots=True)
class ProviderBarPage:
    provider_id: str
    provider_schema_version: str
    canonical_timeframe: CanonicalTimeframe
    rows: tuple[str, ...]
    fetched_at: datetime
    observed_at: datetime
    provider_latency_ms: int
    raw_response: str


@dataclass(frozen=True, slots=True)
class ProviderHealth:
    provider_id: str
    available: bool
    checked_at: datetime
    message: str | None = None


class MarketDataProvider(Protocol):
    provider_id: str

    async def health(self) -> ProviderHealth: ...

    def capabilities(self) -> ProviderCapabilities: ...

    async def fetch_bars(self, request: ProviderBarRequest) -> ProviderBarPage: ...
