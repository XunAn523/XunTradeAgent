from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamRateLimitedError


@dataclass(slots=True)
class _ProviderState:
    tokens: float = 2.0
    updated_at: float = 0.0
    failures: int = 0
    open_until: float = 0.0
    inflight: int = 0


class InMemoryProviderLimiter:
    """One request/sec token bucket plus circuit breaker for a single process."""

    def __init__(
        self,
        rate_per_second: float = 1.0,
        burst: float = 2.0,
        max_inflight: int = 4,
        failure_threshold: int = 5,
        circuit_break_seconds: int = 60,
    ) -> None:
        self._rate = rate_per_second
        self._burst = burst
        self._max_inflight = max_inflight
        self._failure_threshold = failure_threshold
        self._circuit_break_seconds = circuit_break_seconds
        self._states: dict[str, _ProviderState] = {}
        self._lock = asyncio.Lock()

    async def acquire(self, provider_id: str) -> None:
        async with self._lock:
            now = time.monotonic()
            state = self._states.setdefault(provider_id, _ProviderState(updated_at=now, tokens=self._burst))
            if state.open_until > now:
                raise ProviderUnavailableError("Provider circuit breaker is open",details={'stage':'provider_budget','reason':'CIRCUIT_OPEN','retry_after_seconds':state.open_until-now})
            if state.inflight >= self._max_inflight:
                raise UpstreamRateLimitedError("Local Provider concurrency budget is exhausted",details={'stage':'provider_budget','reason':'LOCAL_CONCURRENCY','retry_after_seconds':1})
            elapsed = now - state.updated_at
            state.tokens = min(self._burst, state.tokens + elapsed * self._rate)
            state.updated_at = now
            if state.tokens < 1:
                raise UpstreamRateLimitedError("Local Provider request budget is exhausted",details={'stage':'provider_budget','reason':'LOCAL_RATE_LIMIT','retry_after_seconds':max(1,1/self._rate)})
            state.tokens -= 1
            state.inflight += 1

    async def record_success(self, provider_id: str) -> None:
        async with self._lock:
            state = self._states.setdefault(provider_id, _ProviderState())
            state.failures = 0
            state.inflight = max(0, state.inflight - 1)

    async def record_failure(self, provider_id: str) -> None:
        async with self._lock:
            state = self._states.setdefault(provider_id, _ProviderState())
            state.inflight = max(0, state.inflight - 1)
            state.failures += 1
            if state.failures >= self._failure_threshold:
                state.open_until = time.monotonic() + self._circuit_break_seconds
                state.failures = 0
