from __future__ import annotations

import secrets
from dataclasses import dataclass
from typing import Any


_RELEASE_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0
"""


@dataclass(slots=True)
class RedisSingleFlightLock:
    """Owner-token lock; a late owner can never delete another owner's lock."""

    client: Any
    key: str
    ttl_ms: int = 12_000
    _token: str | None = None

    async def acquire(self) -> bool:
        token = secrets.token_urlsafe(24)
        acquired = await self.client.set(self.key, token, nx=True, px=self.ttl_ms)
        if acquired:
            self._token = token
        return bool(acquired)

    async def release(self) -> None:
        if self._token is not None:
            await self.client.eval(_RELEASE_SCRIPT, 1, self.key, self._token)
            self._token = None
