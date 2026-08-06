"""Provider-neutral depth retrieval with a tiny display-only TTL cache."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone

from platforms.data_hub.domain.canonical_order_book import (
    OrderBookLevel,
    OrderBookSnapshot,
)
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.provider_capability import ProviderStatus
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository
from platforms.data_hub.ports.market_data_provider import (
    OrderBookMarketDataProvider,
    ProviderOrderBookRequest,
)
from platforms.data_hub.ports.provider_rate_limiter import ProviderRateLimiter
from platforms.shared.kernel.errors import (
    MarketDataKindNotSupportedError,
    ProviderNotEnabledError,
    UnknownInstrumentMappingError,
)


class OrderBookQueryService:
    """Serves current depth without persisting or representing it as executable."""

    _ttl_seconds = 2.0

    def __init__(
        self,
        catalog: InstrumentCatalogRepository,
        providers: DataSourceFactory,
        limiter: ProviderRateLimiter,
    ) -> None:
        self._catalog = catalog
        self._providers = providers
        self._limiter = limiter
        self._cache: dict[str, tuple[OrderBookSnapshot, float]] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._locks_guard = asyncio.Lock()

    async def execute(self, provider_id: str, instrument_id: str) -> OrderBookSnapshot:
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
        cache_key = f"market:order-book:v1:{provider_id}:{instrument_id}:{mapping.mapping_version}"
        cached = self._cache.get(cache_key)
        now = time.monotonic()
        if cached is not None and now - cached[1] <= self._ttl_seconds:
            return cached[0]
        lock = await self._lock_for(cache_key)
        async with lock:
            cached = self._cache.get(cache_key)
            now = time.monotonic()
            if cached is not None and now - cached[1] <= self._ttl_seconds:
                return cached[0]
            await self._limiter.acquire(provider_id)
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
                )
                self._cache[cache_key] = (snapshot, time.monotonic())
                await self._limiter.record_success(provider_id)
                return snapshot
            except Exception:
                await self._limiter.record_failure(provider_id)
                raise

    async def _lock_for(self, cache_key: str) -> asyncio.Lock:
        async with self._locks_guard:
            return self._locks.setdefault(cache_key, asyncio.Lock())
