from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

from platforms.data_hub.ports.market_cache import CachedBars


@dataclass(slots=True)
class _MemoryValue:
    value: object
    expires_at: float


class MemoryMarketCache:
    """Test and no-infrastructure fallback; it deliberately has process-local semantics."""

    def __init__(self) -> None:
        self._bars: dict[str, _MemoryValue] = {}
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

    async def set_raw(self, key: str, value: str, ttl_seconds: int) -> None:
        async with self._lock:
            self._raw[key] = _MemoryValue(value=value, expires_at=time.monotonic() + ttl_seconds)
