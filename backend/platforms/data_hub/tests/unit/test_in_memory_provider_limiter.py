from __future__ import annotations

from unittest import IsolatedAsyncioTestCase

from platforms.data_hub.adapters.rate_limit.in_memory_provider_limiter import InMemoryProviderLimiter
from platforms.shared.kernel.errors import UpstreamRateLimitedError


class InMemoryProviderLimiterTests(IsolatedAsyncioTestCase):
    async def test_releases_concurrency_slot_when_request_completes(self) -> None:
        limiter = InMemoryProviderLimiter(rate_per_second=1000, burst=10, max_inflight=1)

        await limiter.acquire("eastmoney_public")
        with self.assertRaises(UpstreamRateLimitedError):
            await limiter.acquire("eastmoney_public")
        await limiter.record_success("eastmoney_public")
        await limiter.acquire("eastmoney_public")
        await limiter.record_failure("eastmoney_public")
