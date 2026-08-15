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
from platforms.data_hub.application.query_trade_tape import TradeTapeQueryService
from platforms.data_hub.domain.canonical_trade_tape import TradeSide, TradeTapeSnapshotStatus
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.ports.market_data_provider import (
    ProviderHealth,
    ProviderTradePrint,
    ProviderTradeTapePage,
    ProviderTradeTapeRequest,
)


class FakeTradeTapeProvider:
    provider_id = "eastmoney_public"

    def __init__(self) -> None:
        self.calls = 0

    def capabilities(self):
        return eastmoney_capabilities()

    async def health(self) -> ProviderHealth:
        return ProviderHealth(self.provider_id, True, datetime.now(timezone.utc))

    async def fetch_trade_tape(
        self, request: ProviderTradeTapeRequest
    ) -> ProviderTradeTapePage:
        self.calls += 1
        now = datetime.now(timezone.utc)
        if self.calls > 1:
            return ProviderTradeTapePage(
                provider_id=self.provider_id,
                provider_schema_version="eastmoney-kline-v1:trade-tape-v1",
                trades=(),
                fetched_at=now,
                observed_at=now,
                provider_latency_ms=4,
                raw_response='{"data":{"details":[]}}',
            )
        return ProviderTradeTapePage(
            provider_id=self.provider_id,
            provider_schema_version="eastmoney-kline-v1:trade-tape-v1",
            trades=(
                ProviderTradePrint(
                    sequence=1,
                    observed_at=now,
                    price=Decimal("1308.55"),
                    quantity=Decimal("16"),
                    side=TradeSide.BUY,
                ),
            ),
            fetched_at=now,
            observed_at=now,
            provider_latency_ms=4,
            raw_response='{"data":{"details":["09:30:00,1308.55,16,1,1"]}}',
        )


class TradeTapeQueryServiceTests(IsolatedAsyncioTestCase):
    async def test_empty_source_response_reuses_last_valid_trade_tape(self) -> None:
        provider = FakeTradeTapeProvider()
        service = TradeTapeQueryService(
            SeededInstrumentCatalogRepository(),
            DataSourceFactory([provider]),
            InMemoryProviderLimiter(rate_per_second=1000, burst=1000, max_inflight=20),
            MemoryMarketCache(),
        )
        service._current_ttl_seconds = -1

        live = await service.collect("eastmoney_public", "EQUITY:CN.SSE:600519", 60)
        cached = await service.collect("eastmoney_public", "EQUITY:CN.SSE:600519", 60)

        self.assertEqual(provider.calls, 2)
        self.assertEqual(live.snapshot_status, TradeTapeSnapshotStatus.LIVE)
        self.assertEqual(cached.snapshot_status, TradeTapeSnapshotStatus.LAST_VALID_SNAPSHOT)
        self.assertEqual(cached.trades, live.trades)
