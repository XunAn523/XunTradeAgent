from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from platforms.data_hub.adapters.cache.redis_singleflight_lock import RedisSingleFlightLock
from platforms.shared.kernel.errors import ProviderUnavailableError


class RedisSingleFlightCoordinator:
    """Waits for the cache-key owner, then lets waiters reuse its cache result."""

    def __init__(self, client: Any, *, lock_ttl_ms: int = 12_000, wait_timeout_seconds: float = 15.0) -> None:
        self._client = client
        self._lock_ttl_ms = lock_ttl_ms
        self._wait_timeout_seconds = wait_timeout_seconds

    @asynccontextmanager
    async def lock(self, key: str) -> AsyncIterator[None]:
        deadline = time.monotonic() + self._wait_timeout_seconds
        lock_key = f"market:singleflight:v1:{key}"
        while True:
            lock = RedisSingleFlightLock(self._client, lock_key, self._lock_ttl_ms)
            if await lock.acquire():
                try:
                    yield
                finally:
                    await lock.release()
                return
            if time.monotonic() >= deadline:
                raise ProviderUnavailableError("Timed out while waiting for an in-flight market refresh")
            await asyncio.sleep(0.05)
