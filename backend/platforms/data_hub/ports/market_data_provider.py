from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, runtime_checkable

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
    """Base contract shared by every source, regardless of payload kinds."""

    provider_id: str

    async def health(self) -> ProviderHealth: ...

    def capabilities(self) -> ProviderCapabilities: ...


@runtime_checkable
class BarMarketDataProvider(MarketDataProvider, Protocol):
    """Optional BAR capability used by the A-share market-query service.

    A quote-only, tick-only, or order-book-only Provider implements the base
    contract plus its own narrow port; it never needs a fake ``fetch_bars``.
    """

    async def fetch_bars(self, request: ProviderBarRequest) -> ProviderBarPage: ...
