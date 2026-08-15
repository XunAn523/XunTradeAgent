from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Protocol, runtime_checkable

from platforms.data_hub.domain.canonical_trade_tape import TradeSide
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
    # True means this page contains the complete history currently exposed by
    # the public source for the requested symbol/timeframe, rather than only a
    # caller-selected trailing window.
    history_complete: bool = False


@dataclass(frozen=True, slots=True)
class ProviderHealth:
    provider_id: str
    available: bool
    checked_at: datetime
    message: str | None = None


@dataclass(frozen=True, slots=True)
class ProviderOrderBookRequest:
    provider_symbol: str


@dataclass(frozen=True, slots=True)
class ProviderOrderBookLevel:
    level: int
    price: Decimal
    quantity: Decimal | None


@dataclass(frozen=True, slots=True)
class ProviderOrderBookPage:
    provider_id: str
    provider_schema_version: str
    bids: tuple[ProviderOrderBookLevel, ...]
    asks: tuple[ProviderOrderBookLevel, ...]
    fetched_at: datetime
    observed_at: datetime
    provider_latency_ms: int
    raw_response: str
    last_price: Decimal | None = None


@dataclass(frozen=True, slots=True)
class ProviderTradeTapeRequest:
    provider_symbol: str
    limit: int


@dataclass(frozen=True, slots=True)
class ProviderTradePrint:
    sequence: int
    observed_at: datetime
    price: Decimal
    quantity: Decimal | None
    side: TradeSide


@dataclass(frozen=True, slots=True)
class ProviderTradeTapePage:
    provider_id: str
    provider_schema_version: str
    trades: tuple[ProviderTradePrint, ...]
    fetched_at: datetime
    observed_at: datetime
    provider_latency_ms: int
    raw_response: str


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


@runtime_checkable
class OrderBookMarketDataProvider(MarketDataProvider, Protocol):
    """Optional canonical depth capability for a provider-specific L1/L2 adapter."""

    async def fetch_order_book(
        self, request: ProviderOrderBookRequest
    ) -> ProviderOrderBookPage: ...


@runtime_checkable
class TradeTapeMarketDataProvider(MarketDataProvider, Protocol):
    """Optional recent-print feed; providers never manufacture trade prints."""

    async def fetch_trade_tape(
        self, request: ProviderTradeTapeRequest
    ) -> ProviderTradeTapePage: ...
