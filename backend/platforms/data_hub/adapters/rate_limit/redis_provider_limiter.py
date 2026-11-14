from __future__ import annotations

import time
from typing import Any

from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamRateLimitedError


_ACQUIRE_SCRIPT = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local rate_per_ms = tonumber(ARGV[2])
local burst = tonumber(ARGV[3])
local max_inflight = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])
local open_until = tonumber(redis.call('HGET', key, 'open_until') or '0')
if open_until > now_ms then
  return {-1, open_until - now_ms}
end
local updated_at = tonumber(redis.call('HGET', key, 'updated_at') or now_ms)
local tokens = tonumber(redis.call('HGET', key, 'tokens') or burst)
local inflight = tonumber(redis.call('HGET', key, 'inflight') or '0')
tokens = math.min(burst, tokens + math.max(0, now_ms - updated_at) * rate_per_ms)
redis.call('HSET', key, 'updated_at', now_ms)
if tokens < 1 then
  redis.call('HSET', key, 'tokens', tokens)
  redis.call('PEXPIRE', key, ttl_ms)
  return 0
end
if inflight >= max_inflight then
  redis.call('HSET', key, 'tokens', tokens)
  redis.call('PEXPIRE', key, ttl_ms)
  return -2
end
redis.call('HSET', key, 'tokens', tokens - 1)
redis.call('HINCRBY', key, 'inflight', 1)
redis.call('PEXPIRE', key, ttl_ms)
return 1
"""

_SUCCESS_SCRIPT = """
local inflight = tonumber(redis.call('HGET', KEYS[1], 'inflight') or '0')
redis.call('HSET', KEYS[1], 'failures', 0, 'inflight', math.max(0, inflight - 1))
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]))
return 1
"""

_FAILURE_SCRIPT = """
local inflight = tonumber(redis.call('HGET', KEYS[1], 'inflight') or '0')
redis.call('HSET', KEYS[1], 'inflight', math.max(0, inflight - 1))
local failures = redis.call('HINCRBY', KEYS[1], 'failures', 1)
if failures >= tonumber(ARGV[1]) then
  redis.call('HSET', KEYS[1], 'failures', 0, 'open_until', tonumber(ARGV[2]) + tonumber(ARGV[3]))
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[4]))
return failures
"""


class RedisProviderLimiter:
    """Redis-atomic token bucket and circuit breaker shared by every API instance."""

    def __init__(
        self,
        client: Any,
        *,
        rate_per_second: float = 1.0,
        burst: float = 2.0,
        max_inflight: int = 4,
        failure_threshold: int = 5,
        circuit_break_seconds: int = 60,
    ) -> None:
        self._client = client
        self._rate_per_second = rate_per_second
        self._burst = burst
        self._max_inflight = max_inflight
        self._failure_threshold = failure_threshold
        self._circuit_break_ms = circuit_break_seconds * 1000
        self._state_ttl_ms = max(120_000, self._circuit_break_ms * 2)

    async def acquire(self, provider_id: str) -> None:
        result = await self._client.eval(
            _ACQUIRE_SCRIPT,
            1,
            self._key(provider_id),
            int(time.time() * 1000),
            self._rate_per_second / 1000,
            self._burst,
            self._max_inflight,
            self._state_ttl_ms,
        )
        code=int(result[0]) if isinstance(result,(list,tuple)) else int(result)
        if code == -1:
            delay=float(result[1])/1000 if isinstance(result,(list,tuple)) else self._circuit_break_ms/1000
            raise ProviderUnavailableError("Provider circuit breaker is open",details={'stage':'provider_budget','reason':'CIRCUIT_OPEN','retry_after_seconds':delay})
        if code == 0:
            raise UpstreamRateLimitedError("Local Provider request budget is exhausted",details={'stage':'provider_budget','reason':'LOCAL_RATE_LIMIT','retry_after_seconds':max(1,1/self._rate_per_second)})
        if code == -2:
            raise UpstreamRateLimitedError("Local Provider concurrency budget is exhausted",details={'stage':'provider_budget','reason':'LOCAL_CONCURRENCY','retry_after_seconds':1})

    async def record_success(self, provider_id: str) -> None:
        await self._client.eval(_SUCCESS_SCRIPT, 1, self._key(provider_id), self._state_ttl_ms)

    async def record_failure(self, provider_id: str) -> None:
        await self._client.eval(
            _FAILURE_SCRIPT,
            1,
            self._key(provider_id),
            self._failure_threshold,
            int(time.time() * 1000),
            self._circuit_break_ms,
            self._state_ttl_ms,
        )

    @staticmethod
    def _key(provider_id: str) -> str:
        return f"market:provider-state:v1:{provider_id}"
