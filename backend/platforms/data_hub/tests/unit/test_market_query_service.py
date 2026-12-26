from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest import IsolatedAsyncioTestCase

from platforms.data_hub.adapters.cache.in_process_singleflight import InProcessSingleFlight
from platforms.data_hub.adapters.cache.memory_market_cache import MemoryMarketCache
from platforms.data_hub.adapters.providers.eastmoney_public.capabilities import eastmoney_capabilities
from platforms.data_hub.adapters.rate_limit.in_memory_provider_limiter import InMemoryProviderLimiter
from platforms.data_hub.adapters.repositories.postgres.market_calendar_repository import ChinaEquityCalendarReader
from platforms.data_hub.adapters.repositories.postgres.seeded_catalog_repository import SeededInstrumentCatalogRepository
from platforms.data_hub.application.query_bars import MarketQueryService
from platforms.data_hub.domain.market_query import MAX_BAR_QUERY_LIMIT, BarQuery, CachePolicy
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.factories.format_transformer_factory import (
    FormatTransformerFactory,
    TransformerRegistration,
)
from platforms.data_hub.ports.market_data_provider import ProviderBarPage, ProviderBarRequest, ProviderHealth
from platforms.data_hub.transformers.eastmoney_kline_v1 import EastMoneyKlineV1Transformer
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar
from platforms.data_hub.domain.market_data_kind import MarketDataKind


class FakeEastMoneyProvider:
    provider_id = "eastmoney_public"

    def __init__(
        self,
        rows: tuple[str, ...],
        delay_seconds: float = 0.0,
        history_complete: bool = False,
    ) -> None:
        self.rows = rows
        self.delay_seconds = delay_seconds
        self.history_complete = history_complete
        self.calls = 0
        self.request_limits: list[int] = []

    def capabilities(self):
        return eastmoney_capabilities()

    async def health(self) -> ProviderHealth:
        return ProviderHealth(self.provider_id, True, datetime.now(timezone.utc))

    async def fetch_bars(self, request: ProviderBarRequest) -> ProviderBarPage:
        self.calls += 1
        self.request_limits.append(request.limit)
        if self.delay_seconds:
            await asyncio.sleep(self.delay_seconds)
        return ProviderBarPage(
            provider_id=self.provider_id,
            provider_schema_version="eastmoney-kline-v1",
            canonical_timeframe=request.timeframe,
            rows=self.rows,
            fetched_at=datetime.now(timezone.utc),
            observed_at=datetime.now(timezone.utc),
            provider_latency_ms=4,
            raw_response='{"data":{"klines":[]}}',
            history_complete=self.history_complete,
        )


class RecordedIngestionWriter:
    def __init__(self) -> None:
        self.calls: list[tuple[AssetClass, tuple[CanonicalMarketBar, ...]]] = []

    async def record_bars(self, *, asset_class: AssetClass, bars: tuple[CanonicalMarketBar, ...]) -> str | None:
        self.calls.append((asset_class, bars))
        return "018f0000-0000-7000-8000-000000000001"


def build_service(
    provider: FakeEastMoneyProvider, ingestion_writer: RecordedIngestionWriter | None = None
) -> MarketQueryService:
    return MarketQueryService(
        SeededInstrumentCatalogRepository(),
        ChinaEquityCalendarReader(),
        DataSourceFactory([provider]),
        FormatTransformerFactory(
            [
                TransformerRegistration(
                    asset_class=AssetClass.EQUITY,
                    data_kind=MarketDataKind.BAR,
                    transformer=EastMoneyKlineV1Transformer(),
                )
            ]
        ),
        MemoryMarketCache(),
        InMemoryProviderLimiter(rate_per_second=1000, burst=1000, max_inflight=20),
        InProcessSingleFlight(),
        ingestion_writer=ingestion_writer,
    )


class MarketQueryServiceTests(IsolatedAsyncioTestCase):
    async def test_query_uses_canonical_cache_after_first_fetch(self) -> None:
        provider = FakeEastMoneyProvider(
            (
                "2026-07-31 09:35,100,101,102,99,1000,100000",
                "2026-07-31 09:40,101,102,103,100,1100,112200",
            )
        )
        service = build_service(provider)
        query = BarQuery(
            provider_id="eastmoney_public",
            instrument_id="EQUITY:CN.SSE:600519",
            timeframe=CanonicalTimeframe.M5,
            limit=2,
        )

        first = await service.execute(query)
        second = await service.execute(query)

        self.assertEqual(provider.calls, 1)
        self.assertEqual(first.bars[0].open_time.isoformat(), "2026-07-31T01:30:00+00:00")
        self.assertEqual(second.cache_status.value, "FRESH")
        self.assertEqual(second.bars[-1].close, first.bars[-1].close)

    async def test_4h_is_derived_from_four_hourly_bars(self) -> None:
        provider = FakeEastMoneyProvider(
            (
                "2026-07-31 10:30,100,101,102,99,100,10000",
                "2026-07-31 11:30,101,103,104,100,200,20000",
                "2026-07-31 14:00,103,102,105,101,300,30000",
                "2026-07-31 15:00,102,106,107,102,400,40000",
            )
        )
        service = build_service(provider)
        result = await service.execute(
            BarQuery(
                provider_id="eastmoney_public",
                instrument_id="EQUITY:CN.SSE:600519",
                timeframe=CanonicalTimeframe.H4,
                limit=1,
            )
        )

        self.assertEqual(provider.calls, 1)
        self.assertEqual(len(result.bars), 1)
        bar = result.bars[0]
        self.assertEqual(bar.timeframe, CanonicalTimeframe.H4)
        self.assertTrue(bar.is_closed)
        self.assertEqual(str(bar.high), "107")
        self.assertEqual(str(bar.low), "99")
        self.assertEqual(str(bar.volume), "100000")
        self.assertEqual(bar.derived_from_timeframe, CanonicalTimeframe.H1)

    async def test_concurrent_cache_misses_share_one_upstream_request(self) -> None:
        provider = FakeEastMoneyProvider(
            ("2026-07-31 09:35,100,101,102,99,1000,100000",),
            delay_seconds=0.02,
        )
        service = build_service(provider)
        query = BarQuery(
            provider_id="eastmoney_public",
            instrument_id="EQUITY:CN.SSE:600519",
            timeframe=CanonicalTimeframe.M5,
            limit=1,
        )

        results = await asyncio.gather(*(service.execute(query) for _ in range(20)))

        self.assertEqual(provider.calls, 1)
        self.assertTrue(all(result.bars for result in results))

    async def test_refresh_writes_one_durable_normalized_batch(self) -> None:
        provider = FakeEastMoneyProvider(("2026-07-31 09:35,100,101,102,99,1000,100000",))
        writer = RecordedIngestionWriter()
        service = build_service(provider, writer)

        await service.execute(
            BarQuery(
                provider_id="eastmoney_public",
                instrument_id="EQUITY:CN.SSE:600519",
                timeframe=CanonicalTimeframe.M5,
                limit=1,
            )
        )

        self.assertEqual(len(writer.calls), 1)
        self.assertEqual(writer.calls[0][0], AssetClass.EQUITY)
        self.assertEqual(writer.calls[0][1][0].instrument_id, "EQUITY:CN.SSE:600519")

    async def test_server_history_collection_is_not_limited_by_chart_window(self) -> None:
        provider = FakeEastMoneyProvider(("2026-07-31 09:35,100,101,102,99,1000,100000",))
        writer = RecordedIngestionWriter()
        service = build_service(provider, writer)

        bars = await service.collect_history(
            provider_id="eastmoney_public",
            instrument_id="EQUITY:CN.SSE:600519",
            timeframe=CanonicalTimeframe.D1,
            limit=2_000,
        )

        self.assertEqual(len(bars), 1)
        self.assertEqual(len(writer.calls), 1)

    async def test_market_query_accepts_the_full_bounded_history_window(self) -> None:
        provider = FakeEastMoneyProvider(("2026-07-31 09:35,100,101,102,99,1000,100000",))
        service = build_service(provider)

        result = await service.execute(
            BarQuery(
                provider_id="eastmoney_public",
                instrument_id="EQUITY:CN.SSE:600519",
                timeframe=CanonicalTimeframe.D1,
                limit=MAX_BAR_QUERY_LIMIT,
            )
        )

        self.assertEqual(provider.request_limits, [MAX_BAR_QUERY_LIMIT])
        self.assertEqual(len(result.bars), 1)

    async def test_live_refresh_merges_the_latest_tail_into_full_history(self) -> None:
        provider = FakeEastMoneyProvider(
            ("2026-07-31 09:35,100,101,102,99,1000,100000",),
            history_complete=True,
        )
        service = build_service(provider)
        query = BarQuery(
            provider_id="eastmoney_public",
            instrument_id="EQUITY:CN.SSE:600519",
            timeframe=CanonicalTimeframe.D1,
            limit=MAX_BAR_QUERY_LIMIT,
        )

        await service.execute(query)
        refreshed = await service.execute(
            BarQuery(
                provider_id=query.provider_id,
                instrument_id=query.instrument_id,
                timeframe=query.timeframe,
                limit=query.limit,
                cache_policy=CachePolicy.REFRESH,
            ),
            allow_refresh=True,
        )

        self.assertEqual(provider.request_limits, [MAX_BAR_QUERY_LIMIT, 2])
        self.assertTrue(refreshed.history_complete)
