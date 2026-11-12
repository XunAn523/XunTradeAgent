from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from platforms.data_hub.application.derive_4h_bars import derive_4h_bars
from platforms.data_hub.domain.canonical_market_bar import BarQueryResult, CanonicalMarketBar
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.market_query import (
    MAX_BAR_QUERY_LIMIT,
    Adjustment,
    BarQuery,
    CachePolicy,
)
from platforms.data_hub.domain.quality import CacheStatus, Freshness
from platforms.data_hub.domain.provider_capability import ProviderStatus
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.factories.format_transformer_factory import FormatTransformerFactory
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository
from platforms.data_hub.ports.market_cache import CachedBars, MarketCache
from platforms.data_hub.ports.market_calendar_reader import MarketCalendarReader
from platforms.data_hub.ports.market_data_provider import BarMarketDataProvider, ProviderBarRequest
from platforms.data_hub.ports.market_fact_store import MarketFactStore
from platforms.data_hub.ports.market_ingestion_writer import MarketIngestionWriter
from platforms.data_hub.ports.provider_rate_limiter import ProviderRateLimiter
from platforms.data_hub.ports.singleflight import SingleFlightCoordinator
from platforms.shared.kernel.errors import (
    CacheMissError,
    MarketDataKindNotSupportedError,
    ProviderNotEnabledError,
    RefreshNotAllowedError,
    TimeframeNotSupportedError,
    UnknownInstrumentMappingError,
)


logger = logging.getLogger(__name__)


class MarketQueryService:
    """Internal cache writer used by the single-worker market-data collector."""

    _ttl_seconds = {
        CanonicalTimeframe.M1: (10, 45),
        CanonicalTimeframe.M5: (20, 120),
        CanonicalTimeframe.M15: (20, 120),
        CanonicalTimeframe.M30: (20, 120),
        CanonicalTimeframe.H1: (20, 120),
        CanonicalTimeframe.H4: (20, 120),
        CanonicalTimeframe.D1: (600, 43_200),
        CanonicalTimeframe.MONTH1: (1_800, 604_800),
    }

    def __init__(
        self,
        catalog: InstrumentCatalogRepository,
        calendars: MarketCalendarReader,
        providers: DataSourceFactory,
        transformers: FormatTransformerFactory,
        cache: MarketCache,
        limiter: ProviderRateLimiter,
        singleflight: SingleFlightCoordinator,
        fact_store: MarketFactStore | None = None,
        ingestion_writer: MarketIngestionWriter | None = None,
    ) -> None:
        self._catalog = catalog
        self._calendars = calendars
        self._providers = providers
        self._transformers = transformers
        self._cache = cache
        self._limiter = limiter
        self._singleflight_coordinator = singleflight
        self._fact_store = fact_store
        self._ingestion_writer = ingestion_writer

    async def execute(self, query: BarQuery, *, allow_refresh: bool = False) -> BarQueryResult:
        import os
        if (os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified'
                and not getattr(self,'_collection_owner',False) and query.cache_policy is not CachePolicy.CACHE_ONLY):
            from dataclasses import replace
            collector=getattr(self,'dispatch_collector',None)
            if collector is None:raise RuntimeError('Unified collection requires Kafka dispatch')
            cached_result=None
            try:cached_result=await self.execute(replace(query,cache_policy=CachePolicy.CACHE_ONLY))
            except CacheMissError:pass
            started=datetime.now(timezone.utc)
            await collector.request_bars(query)
            if cached_result is not None and not allow_refresh:return cached_result
            deadline=asyncio.get_running_loop().time()+12
            while asyncio.get_running_loop().time()<deadline:
                try:
                    result=await self.execute(replace(query,cache_policy=CachePolicy.CACHE_ONLY))
                    if not allow_refresh or result.fetched_at>=started:return result
                except CacheMissError:pass
                await asyncio.sleep(.15)
            raise CacheMissError('Kafka collection is still pending; retry the snapshot request')
        if query.cache_policy is CachePolicy.REFRESH and not allow_refresh:
            raise RefreshNotAllowedError("Forced refresh is not available to the market UI")
        provider = self._providers.create(query.provider_id)
        capabilities = provider.capabilities()
        if capabilities.status is not ProviderStatus.ENABLED:
            raise ProviderNotEnabledError(f"Provider '{query.provider_id}' is not enabled")
        if not capabilities.supports_data_kind(MarketDataKind.BAR):
            raise MarketDataKindNotSupportedError(
                f"Provider '{query.provider_id}' does not support canonical BAR data"
            )
        if not isinstance(provider, BarMarketDataProvider):
            raise MarketDataKindNotSupportedError(
                f"Provider '{query.provider_id}' does not implement BAR retrieval"
            )
        if not capabilities.supports_timeframe(query.timeframe):
            raise TimeframeNotSupportedError(
                f"Provider '{query.provider_id}' does not support '{query.timeframe.value}'"
            )
        if (
            query.timeframe is CanonicalTimeframe.H4
            and query.timeframe in capabilities.derived_timeframes
        ):
            return await self._execute_derived_4h(query)
        return await self._execute_native(query)

    async def collect_history(
        self,
        *,
        provider_id: str,
        instrument_id: str,
        timeframe: CanonicalTimeframe,
        limit: int,
    ) -> tuple[CanonicalMarketBar, ...]:
        """Fetch a bounded server-side historical page and enqueue it durably.

        This is intentionally separate from :class:`BarQuery`: it also writes
        durable facts, whereas the market canvas serves a cached bounded page
        directly to the browser.
        """
        if not 1 <= limit <= MAX_BAR_QUERY_LIMIT:
            raise ValueError("historical collection limit must be between 1 and 50000")
        provider = self._providers.create(provider_id)
        capabilities = provider.capabilities()
        if capabilities.status is not ProviderStatus.ENABLED or not isinstance(provider, BarMarketDataProvider):
            raise ProviderNotEnabledError(f"Provider '{provider_id}' cannot retrieve canonical BAR data")
        if not capabilities.supports_timeframe(timeframe):
            raise TimeframeNotSupportedError(f"Provider '{provider_id}' does not support '{timeframe.value}'")
        if timeframe is CanonicalTimeframe.H4 and timeframe in capabilities.derived_timeframes:
            raise TimeframeNotSupportedError("Historical 4h collection must be derived from persisted 1h bars")
        instrument = await self._catalog.get(instrument_id)
        mapping = await self._catalog.get_mapping(instrument_id, provider_id, datetime.now(timezone.utc))
        if instrument is None or mapping is None:
            raise UnknownInstrumentMappingError("No effective instrument/provider mapping exists")
        calendar = await self._calendars.get_for_instrument(instrument_id)
        await self._limiter.acquire(provider_id)
        try:
            page = await provider.fetch_bars(
                ProviderBarRequest(
                    provider_symbol=mapping.provider_symbol,
                    timeframe=timeframe,
                    adjustment=Adjustment.NONE,
                    limit=limit,
                )
            )
            transformer = self._transformers.resolve_bar(
                provider_id, instrument.asset_class, page.provider_schema_version
            )
            bars = tuple(bar for bar in transformer.to_canonical(page, instrument, mapping, calendar) if bar.is_closed)
            bars = bars[-limit:]
            if self._ingestion_writer is not None:
                await self._ingestion_writer.record_bars(asset_class=instrument.asset_class, bars=bars)
            elif self._fact_store is not None:
                await self._fact_store.append_bar_revisions(asset_class=instrument.asset_class, bars=bars)
            await self._limiter.record_success(provider_id)
            return bars
        except Exception:
            await self._limiter.record_failure(provider_id)
            raise

    async def _execute_native(self, query: BarQuery) -> BarQueryResult:
        mapping = await self._catalog.get_mapping(
            query.instrument_id, query.provider_id, datetime.now(timezone.utc)
        )
        if mapping is None:
            raise UnknownInstrumentMappingError("No effective Provider symbol mapping exists")
        instrument = await self._catalog.get(query.instrument_id)
        if instrument is None:
            raise UnknownInstrumentMappingError(f"Unknown instrument '{query.instrument_id}'")
        provider = self._providers.create(query.provider_id)
        transformer = self._transformers.resolve_bar(
            query.provider_id,
            instrument.asset_class,
            provider.capabilities().provider_schema_version,
        )
        cache_key = self._cache_key(
            query,
            mapping.mapping_version,
            provider.capabilities().provider_schema_version,
            transformer.transformer_version,
        )
        cached = await self._cache.get_bars(cache_key)
        age_seconds = self._age_seconds(cached)
        soft_ttl, hard_ttl = self._ttl_seconds[query.timeframe]

        if query.cache_policy is CachePolicy.CACHE_ONLY:
            if cached is None or age_seconds > hard_ttl:
                raise CacheMissError("No valid market cache entry exists")
            return self._result_from_cached(query, cached, CacheStatus.FRESH if age_seconds <= soft_ttl else CacheStatus.STALE)

        if query.cache_policy is CachePolicy.CACHE_FIRST and cached is not None:
            if age_seconds <= soft_ttl:
                return self._result_from_cached(query, cached, CacheStatus.FRESH)
            if age_seconds <= hard_ttl:
                import os
                if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
                    collector=getattr(self,'dispatch_collector',None)
                    if collector is None:raise RuntimeError('Unified refresh requires a Kafka collector')
                    await collector.request_bars(query)
                else:asyncio.create_task(self._refresh_in_background(query, cache_key, cached.created_at))
                return self._result_from_cached(query, cached, CacheStatus.STALE_REVALIDATING)

        try:
            refreshed = await self._refresh(query, cache_key, cached.created_at if cached else None)
        except Exception:
            if cached is not None and age_seconds <= hard_ttl and query.cache_policy is CachePolicy.REFRESH:
                return self._result_from_cached(query, cached, CacheStatus.STALE)
            raise
        return self._result_from_cached(query, refreshed, CacheStatus.MISS)

    async def _execute_derived_4h(self, query: BarQuery) -> BarQueryResult:
        hourly_query = BarQuery(
            provider_id=query.provider_id,
            instrument_id=query.instrument_id,
            timeframe=CanonicalTimeframe.H1,
            adjustment=query.adjustment,
            # A derived four-hour chart may need four hourly bars per output
            # bar.  The native public-provider maximum is still respected;
            # returning fewer derived bars is then an upstream-history fact,
            # not a hidden market-UI truncation.
            limit=min(MAX_BAR_QUERY_LIMIT, max(8, query.limit * 4)),
            include_forming=query.include_forming,
            cache_policy=query.cache_policy,
        )
        hourly_result = await self._execute_native(hourly_query)
        calendar = await self._calendars.get_for_instrument(query.instrument_id)
        derived_bars = derive_4h_bars(hourly_result.bars, calendar, query.include_forming)
        bars = derived_bars[-query.limit :]
        return BarQueryResult(
            bars=bars,
            cache_status=hourly_result.cache_status,
            freshness=hourly_result.freshness,
            fetched_at=hourly_result.fetched_at,
            observed_at=hourly_result.observed_at,
            stale_age_ms=hourly_result.stale_age_ms,
            provider_latency_ms=hourly_result.provider_latency_ms,
            history_complete=hourly_result.history_complete and len(derived_bars) <= query.limit,
        )

    async def _refresh(self, query: BarQuery, cache_key: str, requested_created_at: datetime | None) -> CachedBars:
        async with self._singleflight_coordinator.lock(cache_key):
            current = await self._cache.get_bars(cache_key)
            if current is not None and (
                requested_created_at is None or current.created_at > requested_created_at
            ):
                return current
            instrument = await self._catalog.get(query.instrument_id)
            if instrument is None:
                raise UnknownInstrumentMappingError(f"Unknown instrument '{query.instrument_id}'")
            mapping = await self._catalog.get_mapping(
                query.instrument_id, query.provider_id, datetime.now(timezone.utc)
            )
            if mapping is None:
                raise UnknownInstrumentMappingError("No effective Provider symbol mapping exists")
            calendar = await self._calendars.get_for_instrument(query.instrument_id)
            provider = self._providers.create(query.provider_id)
            await self._limiter.acquire(query.provider_id)
            try:
                # Once a full bounded history snapshot exists, a live refresh
                # only needs its changing tail.  Re-fetching tens of thousands
                # of public-web rows every polling cycle would add latency and
                # needlessly exhaust provider request budgets.
                incremental_refresh = (
                    current is not None
                    and current.history_complete
                    and query.limit == MAX_BAR_QUERY_LIMIT
                )
                page = await provider.fetch_bars(
                    ProviderBarRequest(
                        provider_symbol=mapping.provider_symbol,
                        timeframe=query.timeframe,
                        adjustment=query.adjustment,
                        limit=2 if incremental_refresh else query.limit,
                    )
                )
                transformer = self._transformers.resolve_bar(
                    query.provider_id,
                    instrument.asset_class,
                    page.provider_schema_version,
                )
                incoming_bars = tuple(transformer.to_canonical(page, instrument, mapping, calendar))
                if not query.include_forming:
                    incoming_bars = tuple(bar for bar in incoming_bars if bar.is_closed)
                if incremental_refresh:
                    # `open_time` is the canonical identity of a bar revision
                    # in one instrument/timeframe.  A forming tail bar is thus
                    # atomically replaced while older complete history stays
                    # untouched in the full cache entry.
                    bars_by_open_time = {bar.open_time: bar for bar in current.bars}
                    bars_by_open_time.update({bar.open_time: bar for bar in incoming_bars})
                    all_bars = tuple(
                        bar for _, bar in sorted(bars_by_open_time.items(), key=lambda item: item[0])
                    )
                    history_complete = current.history_complete
                    durable_bars = incoming_bars
                else:
                    all_bars = incoming_bars
                    history_complete = page.history_complete and len(all_bars) <= query.limit
                    durable_bars = all_bars
                bars = all_bars[-query.limit :]
                value = CachedBars(
                    bars=bars,
                    fetched_at=page.fetched_at,
                    observed_at=page.observed_at,
                    provider_latency_ms=page.provider_latency_ms,
                    created_at=datetime.now(timezone.utc),
                    history_complete=history_complete,
                )
                _, hard_ttl = self._ttl_seconds[query.timeframe]
                await self._cache.set_bars(cache_key, value, hard_ttl)
                await self._cache.set_raw(
                    self._raw_cache_key(
                        query,
                        mapping.provider_symbol,
                        page.provider_schema_version,
                    ),
                    page.raw_response,
                    min(hard_ttl, 120),
                )
                if self._ingestion_writer is not None:
                    try:
                        await self._ingestion_writer.record_bars(
                            asset_class=instrument.asset_class,
                            bars=durable_bars,
                        )
                    except Exception:
                        # The collector can still return an authentic provider response
                        # during a temporary PostgreSQL/Event outage.  Redis records the
                        # short-lived result and a later refresh retries the hand-off.
                        logger.warning(
                            "durable market ingestion hand-off failed",
                            exc_info=True,
                            extra={"provider_id": query.provider_id, "instrument_id": query.instrument_id},
                        )
                        import os
                        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':raise
                elif self._fact_store is not None:
                    # Compatibility mode for isolated unit tests and deployments that
                    # have not enabled Kafka/Flink yet.  Durable deployments wire the
                    # ingestion writer above and never bypass the event pipeline.
                    try:
                        await self._fact_store.append_bar_revisions(
                            asset_class=instrument.asset_class,
                            bars=durable_bars,
                        )
                    except Exception:
                        logger.warning(
                            "market fact compatibility projection failed",
                            exc_info=True,
                            extra={"provider_id": query.provider_id, "instrument_id": query.instrument_id},
                        )
                await self._limiter.record_success(query.provider_id)
                return value
            except Exception:
                await self._limiter.record_failure(query.provider_id)
                raise

    async def _refresh_in_background(
        self,
        query: BarQuery,
        cache_key: str,
        requested_created_at: datetime,
    ) -> None:
        try:
            await self._refresh(query, cache_key, requested_created_at)
        except Exception:
            logger.warning(
                "background market refresh failed",
                exc_info=True,
                extra={"provider_id": query.provider_id, "instrument_id": query.instrument_id},
            )

    @staticmethod
    def _age_seconds(cached: CachedBars | None) -> float:
        if cached is None:
            return float("inf")
        return max(0.0, (datetime.now(timezone.utc) - cached.created_at).total_seconds())

    @staticmethod
    def _cache_key(
        query: BarQuery,
        mapping_version: str,
        provider_schema_version: str,
        transformer_version: str,
    ) -> str:
        return (
            f"market:bars:v2:{query.provider_id}:{query.instrument_id}:{query.timeframe.value}:"
            f"{query.adjustment.value}:{query.range_bucket}:forming-{str(query.include_forming).lower()}:"
            f"{provider_schema_version}:"
            f"{transformer_version}:{mapping_version}"
        )

    @staticmethod
    def _raw_cache_key(
        query: BarQuery,
        provider_symbol: str,
        provider_schema_version: str,
    ) -> str:
        return (
            f"market:raw:v2:{query.provider_id}:{provider_symbol}:{query.timeframe.value}:"
            f"{query.adjustment.value}:{query.range_bucket}:forming-{str(query.include_forming).lower()}:"
            f"{provider_schema_version}"
        )

    @staticmethod
    def _result_from_cached(query: BarQuery, cached: CachedBars, status: CacheStatus) -> BarQueryResult:
        age_ms = round(max(0.0, (datetime.now(timezone.utc) - cached.created_at).total_seconds()) * 1000)
        freshness = Freshness.FRESH if status is CacheStatus.FRESH else Freshness.STALE
        return BarQueryResult(
            bars=cached.bars[-query.limit :],
            cache_status=status,
            freshness=freshness,
            fetched_at=cached.fetched_at,
            observed_at=cached.observed_at,
            stale_age_ms=age_ms,
            provider_latency_ms=cached.provider_latency_ms,
            history_complete=cached.history_complete,
        )
