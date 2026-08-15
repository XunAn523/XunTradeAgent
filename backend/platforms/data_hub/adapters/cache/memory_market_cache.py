from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

from platforms.data_hub.ports.market_cache import CachedBars, CachedOrderBook, CachedTradeTape


@dataclass(slots=True)
class _MemoryValue:
    value: object
    expires_at: float


class MemoryMarketCache:
    """Test and no-infrastructure fallback; it deliberately has process-local semantics."""

    def __init__(self) -> None:
        self._bars: dict[str, _MemoryValue] = {}
        self._order_books: dict[str, _MemoryValue] = {}
        self._trade_tapes: dict[str, _MemoryValue] = {}
        self._raw: dict[str, _MemoryValue] = {}
        self._lock = asyncio.Lock()

    async def get_bars(self, key: str) -> CachedBars | None:
        async with self._lock:
            item = self._bars.get(key)
            if item is None or item.expires_at < time.monotonic():
                self._bars.pop(key, None)
                return None
            return item.value if isinstance(item.value, CachedBars) else None

    async def set_bars(self, key: str, value: CachedBars, ttl_seconds: int) -> None:
        async with self._lock:
            self._bars[key] = _MemoryValue(value=value, expires_at=time.monotonic() + ttl_seconds)

    async def get_order_book(self, key: str) -> CachedOrderBook | None:
        async with self._lock:
            item = self._order_books.get(key)
            if item is None or item.expires_at < time.monotonic():
                self._order_books.pop(key, None)
                return None
            return item.value if isinstance(item.value, CachedOrderBook) else None

    async def set_order_book(
        self, key: str, value: CachedOrderBook, ttl_seconds: int
    ) -> None:
        async with self._lock:
            self._order_books[key] = _MemoryValue(
                value=value,
                expires_at=time.monotonic() + ttl_seconds,
            )

    async def get_trade_tape(self, key: str) -> CachedTradeTape | None:
        async with self._lock:
            item = self._trade_tapes.get(key)
            if item is None or item.expires_at < time.monotonic():
                self._trade_tapes.pop(key, None)
                return None
            return item.value if isinstance(item.value, CachedTradeTape) else None

    async def set_trade_tape(
        self, key: str, value: CachedTradeTape, ttl_seconds: int
    ) -> None:
        async with self._lock:
            self._trade_tapes[key] = _MemoryValue(
                value=value,
                expires_at=time.monotonic() + ttl_seconds,
            )

    async def set_raw(self, key: str, value: str, ttl_seconds: int) -> None:
        async with self._lock:
            self._raw[key] = _MemoryValue(value=value, expires_at=time.monotonic() + ttl_seconds)
