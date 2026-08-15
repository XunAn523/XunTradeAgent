from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar
from platforms.data_hub.domain.canonical_order_book import OrderBookSnapshot
from platforms.data_hub.domain.canonical_trade_tape import TradeTapeSnapshot


@dataclass(frozen=True, slots=True)
class CachedBars:
    bars: tuple[CanonicalMarketBar, ...]
    fetched_at: datetime
    observed_at: datetime
    provider_latency_ms: int
    created_at: datetime
    history_complete: bool = False


@dataclass(frozen=True, slots=True)
class CachedOrderBook:
    """A last-known valid display-only depth frame kept outside K-line storage."""

    snapshot: OrderBookSnapshot
    created_at: datetime


@dataclass(frozen=True, slots=True)
class CachedTradeTape:
    """Recent public prints kept only for market-display subscriptions."""

    snapshot: TradeTapeSnapshot
    created_at: datetime


class MarketCache(Protocol):
    async def get_bars(self, key: str) -> CachedBars | None: ...

    async def set_bars(self, key: str, value: CachedBars, ttl_seconds: int) -> None: ...

    async def get_order_book(self, key: str) -> CachedOrderBook | None: ...

    async def set_order_book(
        self, key: str, value: CachedOrderBook, ttl_seconds: int
    ) -> None: ...

    async def get_trade_tape(self, key: str) -> CachedTradeTape | None: ...

    async def set_trade_tape(
        self, key: str, value: CachedTradeTape, ttl_seconds: int
    ) -> None: ...

    async def set_raw(self, key: str, value: str, ttl_seconds: int) -> None: ...
