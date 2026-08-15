"""Provider-neutral depth retrieval with a tiny display-only TTL cache."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timezone

from platforms.data_hub.domain.canonical_order_book import (
    OrderBookLevel,
    OrderBookSnapshot,
    OrderBookSnapshotStatus,
)
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.provider_capability import ProviderStatus
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository
from platforms.data_hub.ports.market_cache import CachedOrderBook, MarketCache
from platforms.data_hub.ports.market_data_provider import (
    OrderBookMarketDataProvider,
    ProviderOrderBookRequest,
)
from platforms.data_hub.ports.provider_rate_limiter import ProviderRateLimiter
from platforms.shared.kernel.errors import (
    CacheMissError,
    MarketDataKindNotSupportedError,
    ProviderNotEnabledError,
    UpstreamRateLimitedError,
    UnknownInstrumentMappingError,
)


class OrderBookQueryService:
    """Serves current depth without persisting or representing it as executable."""

    _current_ttl_seconds = 2
    _last_valid_ttl_seconds = 14 * 24 * 60 * 60
    _budget_retry_attempts = 8
    _budget_retry_delay_seconds = 0.25

    def __init__(
        self,
        catalog: InstrumentCatalogRepository,
        providers: DataSourceFactory,
        limiter: ProviderRateLimiter,
        cache: MarketCache,
    ) -> None:
        self._catalog = catalog
        self._providers = providers
        self._limiter = limiter
        self._cache = cache
        self._locks: dict[str, asyncio.Lock] = {}
        self._locks_guard = asyncio.Lock()

    async def read_cached(self, provider_id: str, instrument_id: str) -> OrderBookSnapshot:
        """Read depth from cache only; public-web collection happens in the worker."""

        provider = self._providers.create(provider_id)
        capabilities = provider.capabilities()
        if capabilities.status is not ProviderStatus.ENABLED:
            raise ProviderNotEnabledError(f"Provider '{provider_id}' is not enabled")
        if not capabilities.supports_data_kind(MarketDataKind.ORDER_BOOK):
            raise MarketDataKindNotSupportedError(
                f"Provider '{provider_id}' does not support canonical ORDER_BOOK data"
            )
        instrument = await self._catalog.get(instrument_id)
        if instrument is None:
            raise UnknownInstrumentMappingError(f"Unknown instrument '{instrument_id}'")
        mapping = await self._catalog.get_mapping(
            instrument_id, provider_id, datetime.now(timezone.utc)
        )
        if mapping is None:
            raise UnknownInstrumentMappingError("No effective Provider symbol mapping exists")
        cache_prefix = f"market:order-book:v2:{provider_id}:{instrument_id}:{mapping.mapping_version}"
        cached = await self._cache.get_order_book(f"{cache_prefix}:current")
        if cached is not None:
            return cached.snapshot
        last_valid = await self._cache.get_order_book(f"{cache_prefix}:last-valid")
        if last_valid is not None:
            return replace(
                last_valid.snapshot,
                snapshot_status=OrderBookSnapshotStatus.LAST_VALID_SNAPSHOT,
            )
        raise CacheMissError("No cached order-book snapshot is available yet")

    async def execute(self, provider_id: str, instrument_id: str) -> OrderBookSnapshot:
        """Backward-compatible internal crawler entry point; do not call from HTTP reads."""

        return await self.collect(provider_id, instrument_id)

    async def collect(self, provider_id: str, instrument_id: str) -> OrderBookSnapshot:
        """Fetch one depth snapshot for the single-worker collector and populate cache."""

        provider = self._providers.create(provider_id)
        capabilities = provider.capabilities()
        if capabilities.status is not ProviderStatus.ENABLED:
            raise ProviderNotEnabledError(f"Provider '{provider_id}' is not enabled")
        if not capabilities.supports_data_kind(MarketDataKind.ORDER_BOOK):
            raise MarketDataKindNotSupportedError(
                f"Provider '{provider_id}' does not support canonical ORDER_BOOK data"
            )
        if not isinstance(provider, OrderBookMarketDataProvider):
            raise MarketDataKindNotSupportedError(
                f"Provider '{provider_id}' does not implement ORDER_BOOK retrieval"
            )
        instrument = await self._catalog.get(instrument_id)
        if instrument is None:
            raise UnknownInstrumentMappingError(f"Unknown instrument '{instrument_id}'")
        mapping = await self._catalog.get_mapping(
            instrument_id, provider_id, datetime.now(timezone.utc)
        )
        if mapping is None:
            raise UnknownInstrumentMappingError("No effective Provider symbol mapping exists")
        cache_prefix = f"market:order-book:v2:{provider_id}:{instrument_id}:{mapping.mapping_version}"
        current_cache_key = f"{cache_prefix}:current"
        last_valid_cache_key = f"{cache_prefix}:last-valid"
        cached = await self._cache.get_order_book(current_cache_key)
        if cached is not None:
            return cached.snapshot
        lock = await self._lock_for(cache_prefix)
        async with lock:
            cached = await self._cache.get_order_book(current_cache_key)
            if cached is not None:
                return cached.snapshot
            try:
                await self._acquire_with_short_wait(provider_id)
            except UpstreamRateLimitedError:
                last_valid = await self._cache.get_order_book(last_valid_cache_key)
                if last_valid is not None:
                    return await self._serve_last_valid_snapshot(current_cache_key, last_valid)
                raise
            try:
                page = await provider.fetch_order_book(
                    ProviderOrderBookRequest(provider_symbol=mapping.provider_symbol)
                )
                snapshot = OrderBookSnapshot(
                    instrument_id=instrument_id,
                    provider_id=provider_id,
                    provider_schema_version=page.provider_schema_version,
                    bids=tuple(
                        OrderBookLevel(level.level, level.price, level.quantity)
                        for level in page.bids
                    ),
                    asks=tuple(
                        OrderBookLevel(level.level, level.price, level.quantity)
                        for level in page.asks
                    ),
                    fetched_at=page.fetched_at,
                    observed_at=page.observed_at,
                    provider_latency_ms=page.provider_latency_ms,
                    last_price=page.last_price,
                )
                if snapshot.bids or snapshot.asks or snapshot.last_price is not None:
                    cached_snapshot = CachedOrderBook(
                        snapshot=snapshot,
                        created_at=datetime.now(timezone.utc),
                    )
                    await self._cache.set_order_book(
                        current_cache_key,
                        cached_snapshot,
                        self._current_ttl_seconds,
                    )
                    await self._cache.set_order_book(
                        last_valid_cache_key,
                        cached_snapshot,
                        self._last_valid_ttl_seconds,
                    )
                else:
                    last_valid = await self._cache.get_order_book(last_valid_cache_key)
                    if last_valid is not None:
                        snapshot = await self._serve_last_valid_snapshot(
                            current_cache_key,
                            last_valid,
                        )
                    else:
                        await self._cache.set_order_book(
                            current_cache_key,
                            CachedOrderBook(
                                snapshot=snapshot,
                                created_at=datetime.now(timezone.utc),
                            ),
                            self._current_ttl_seconds,
                        )
                await self._limiter.record_success(provider_id)
                return snapshot
            except Exception:
                await self._limiter.record_failure(provider_id)
                last_valid = await self._cache.get_order_book(last_valid_cache_key)
                if last_valid is not None:
                    return await self._serve_last_valid_snapshot(current_cache_key, last_valid)
                raise

    async def _lock_for(self, cache_key: str) -> asyncio.Lock:
        async with self._locks_guard:
            return self._locks.setdefault(cache_key, asyncio.Lock())

    async def _acquire_with_short_wait(self, provider_id: str) -> None:
        """Absorb short shared-budget contention from the terminal's parallel calls."""

        for attempt in range(self._budget_retry_attempts):
            try:
                await self._limiter.acquire(provider_id)
                return
            except UpstreamRateLimitedError:
                if attempt == self._budget_retry_attempts - 1:
                    raise
                await asyncio.sleep(self._budget_retry_delay_seconds)

    async def _serve_last_valid_snapshot(
        self,
        current_cache_key: str,
        last_valid: CachedOrderBook,
    ) -> OrderBookSnapshot:
        snapshot = replace(
            last_valid.snapshot,
            snapshot_status=OrderBookSnapshotStatus.LAST_VALID_SNAPSHOT,
        )
        await self._cache.set_order_book(
            current_cache_key,
            CachedOrderBook(
                snapshot=snapshot,
                created_at=datetime.now(timezone.utc),
            ),
            self._current_ttl_seconds,
        )
        return snapshot
