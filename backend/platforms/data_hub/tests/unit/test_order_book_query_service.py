from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from unittest import IsolatedAsyncioTestCase

from platforms.data_hub.adapters.cache.memory_market_cache import MemoryMarketCache
from platforms.data_hub.adapters.providers.eastmoney_public.capabilities import eastmoney_capabilities
from platforms.data_hub.adapters.rate_limit.in_memory_provider_limiter import InMemoryProviderLimiter
from platforms.data_hub.adapters.repositories.postgres.seeded_catalog_repository import (
    SeededInstrumentCatalogRepository,
)
from platforms.data_hub.application.query_order_book import OrderBookQueryService
from platforms.data_hub.domain.canonical_order_book import OrderBookSnapshotStatus
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.ports.market_data_provider import (
    ProviderHealth,
    ProviderOrderBookLevel,
    ProviderOrderBookPage,
    ProviderOrderBookRequest,
)
from platforms.shared.kernel.errors import UpstreamRateLimitedError


class FakeOrderBookProvider:
    provider_id = "eastmoney_public"

    def __init__(self) -> None:
        self.calls = 0

    def capabilities(self):
        return eastmoney_capabilities()

    async def health(self) -> ProviderHealth:
        return ProviderHealth(self.provider_id, True, datetime.now(timezone.utc))

    async def fetch_order_book(
        self, request: ProviderOrderBookRequest
    ) -> ProviderOrderBookPage:
        self.calls += 1
        now = datetime.now(timezone.utc)
        if self.calls > 1:
            return ProviderOrderBookPage(
                provider_id=self.provider_id,
                provider_schema_version="eastmoney-kline-v1:order-book-v1",
                bids=(),
                asks=(),
                fetched_at=now,
                observed_at=now,
                provider_latency_ms=4,
                raw_response='{"data":{}}',
            )
        return ProviderOrderBookPage(
            provider_id=self.provider_id,
            provider_schema_version="eastmoney-kline-v1:order-book-v1",
            bids=(ProviderOrderBookLevel(1, Decimal("1308.55"), Decimal("16")),),
            asks=(ProviderOrderBookLevel(1, Decimal("1308.60"), Decimal("12")),),
            fetched_at=now,
            observed_at=now,
            provider_latency_ms=4,
            raw_response='{"data":{"f39":1308.55}}',
            last_price=Decimal("1308.58"),
        )


class BudgetExhaustedLimiter:
    async def acquire(self, provider_id: str) -> None:
        raise UpstreamRateLimitedError("Local Provider request budget is exhausted")

    async def record_success(self, provider_id: str) -> None:
        return None

    async def record_failure(self, provider_id: str) -> None:
        return None


class OrderBookQueryServiceTests(IsolatedAsyncioTestCase):
    async def test_empty_closed_source_response_reuses_last_valid_depth_frame(self) -> None:
        provider = FakeOrderBookProvider()
        service = OrderBookQueryService(
            SeededInstrumentCatalogRepository(),
            DataSourceFactory([provider]),
            InMemoryProviderLimiter(rate_per_second=1000, burst=1000, max_inflight=20),
            MemoryMarketCache(),
        )
        service._current_ttl_seconds = -1

        live = await service.execute("eastmoney_public", "EQUITY:CN.SSE:600519")
        closed = await service.execute("eastmoney_public", "EQUITY:CN.SSE:600519")

        self.assertEqual(provider.calls, 2)
        self.assertEqual(live.snapshot_status, OrderBookSnapshotStatus.LIVE)
        self.assertEqual(live.last_price, Decimal("1308.58"))
        self.assertEqual(closed.snapshot_status, OrderBookSnapshotStatus.LAST_VALID_SNAPSHOT)
        self.assertEqual(closed.bids, live.bids)
        self.assertEqual(closed.asks, live.asks)
        self.assertEqual(closed.observed_at, live.observed_at)

    async def test_shared_budget_contention_reuses_last_valid_depth_frame(self) -> None:
        provider = FakeOrderBookProvider()
        service = OrderBookQueryService(
            SeededInstrumentCatalogRepository(),
            DataSourceFactory([provider]),
            InMemoryProviderLimiter(rate_per_second=1000, burst=1000, max_inflight=20),
            MemoryMarketCache(),
        )
        service._current_ttl_seconds = -1
        service._budget_retry_attempts = 1

        live = await service.execute("eastmoney_public", "EQUITY:CN.SSE:600519")
        service._limiter = BudgetExhaustedLimiter()
        fallback = await service.execute("eastmoney_public", "EQUITY:CN.SSE:600519")

        self.assertEqual(provider.calls, 1)
        self.assertEqual(fallback.snapshot_status, OrderBookSnapshotStatus.LAST_VALID_SNAPSHOT)
        self.assertEqual(fallback.bids, live.bids)
