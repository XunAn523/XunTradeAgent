"""Cache-backed, provider-neutral recent trade tape retrieval."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timezone

from platforms.data_hub.domain.canonical_trade_tape import (
    TradePrint,
    TradeTapeSnapshot,
    TradeTapeSnapshotStatus,
)
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.provider_capability import ProviderStatus
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository
from platforms.data_hub.ports.market_cache import CachedTradeTape, MarketCache
from platforms.data_hub.ports.market_data_provider import (
    ProviderTradeTapeRequest,
    TradeTapeMarketDataProvider,
)
from platforms.data_hub.ports.provider_rate_limiter import ProviderRateLimiter
from platforms.shared.kernel.errors import (
    CacheMissError,
    MarketDataKindNotSupportedError,
    ProviderNotEnabledError,
    UpstreamRateLimitedError,
    UnknownInstrumentMappingError,
)


class TradeTapeQueryService:
    """Serves display-only recent prints through the shared crawler cache."""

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

    async def read_cached(
        self, provider_id: str, instrument_id: str, limit: int
    ) -> TradeTapeSnapshot:
        _, cache_prefix = await self._resolve(provider_id, instrument_id, limit)
        cached = await self._cache.get_trade_tape(f"{cache_prefix}:current")
        if cached is not None:
            return cached.snapshot
        last_valid = await self._cache.get_trade_tape(f"{cache_prefix}:last-valid")
        if last_valid is not None:
            return replace(
                last_valid.snapshot,
                snapshot_status=TradeTapeSnapshotStatus.LAST_VALID_SNAPSHOT,
            )
        raise CacheMissError("No cached trade-tape snapshot is available yet")

    async def collect(
        self, provider_id: str, instrument_id: str, limit: int
    ) -> TradeTapeSnapshot:
        provider, cache_prefix = await self._resolve(provider_id, instrument_id, limit)
        if not isinstance(provider, TradeTapeMarketDataProvider):
            raise MarketDataKindNotSupportedError(
                f"Provider '{provider_id}' does not implement TICK retrieval"
            )
        current_cache_key = f"{cache_prefix}:current"
        last_valid_cache_key = f"{cache_prefix}:last-valid"
        cached = await self._cache.get_trade_tape(current_cache_key)
        if cached is not None:
            return cached.snapshot
        lock = await self._lock_for(cache_prefix)
        async with lock:
            cached = await self._cache.get_trade_tape(current_cache_key)
            if cached is not None:
                return cached.snapshot
            try:
                await self._acquire_with_short_wait(provider_id)
            except UpstreamRateLimitedError:
                last_valid = await self._cache.get_trade_tape(last_valid_cache_key)
                if last_valid is not None:
                    return await self._serve_last_valid_snapshot(current_cache_key, last_valid)
                raise
            try:
                mapping = await self._mapping(provider_id, instrument_id)
                page = await provider.fetch_trade_tape(
                    ProviderTradeTapeRequest(mapping.provider_symbol, limit)
                )
                snapshot = TradeTapeSnapshot(
                    instrument_id=instrument_id,
                    provider_id=provider_id,
                    provider_schema_version=page.provider_schema_version,
                    trades=tuple(
                        TradePrint(
                            sequence=trade.sequence,
                            observed_at=trade.observed_at,
                            price=trade.price,
                            quantity=trade.quantity,
                            side=trade.side,
                        )
                        for trade in page.trades
                    ),
                    fetched_at=page.fetched_at,
                    observed_at=page.observed_at,
                    provider_latency_ms=page.provider_latency_ms,
                )
                if snapshot.trades:
                    cached_snapshot = CachedTradeTape(
                        snapshot=snapshot,
                        created_at=datetime.now(timezone.utc),
                    )
                    await self._cache.set_trade_tape(
                        current_cache_key, cached_snapshot, self._current_ttl_seconds
                    )
                    await self._cache.set_trade_tape(
                        last_valid_cache_key, cached_snapshot, self._last_valid_ttl_seconds
                    )
                else:
                    last_valid = await self._cache.get_trade_tape(last_valid_cache_key)
                    if last_valid is not None:
                        snapshot = await self._serve_last_valid_snapshot(
                            current_cache_key, last_valid
                        )
                    else:
                        await self._cache.set_trade_tape(
                            current_cache_key,
                            CachedTradeTape(
                                snapshot=snapshot,
                                created_at=datetime.now(timezone.utc),
                            ),
                            self._current_ttl_seconds,
                        )
                await self._limiter.record_success(provider_id)
                return snapshot
            except Exception:
                await self._limiter.record_failure(provider_id)
                last_valid = await self._cache.get_trade_tape(last_valid_cache_key)
                if last_valid is not None:
                    return await self._serve_last_valid_snapshot(current_cache_key, last_valid)
                raise

    async def _resolve(
        self, provider_id: str, instrument_id: str, limit: int
    ) -> tuple[object, str]:
        # Public sources expose a bounded intraday tape. The UI asks for the
        # provider's full available page (up to 10,000), then virtualizes it
        # client-side instead of truncating the collected history.
        if not 1 <= limit <= 10_000:
            raise ValueError("Trade-tape limit must be between 1 and 10000")
        provider = self._providers.create(provider_id)
        capabilities = provider.capabilities()
        if capabilities.status is not ProviderStatus.ENABLED:
            raise ProviderNotEnabledError(f"Provider '{provider_id}' is not enabled")
        if not capabilities.supports_data_kind(MarketDataKind.TICK):
            raise MarketDataKindNotSupportedError(
                f"Provider '{provider_id}' does not support canonical TICK data"
            )
        mapping = await self._mapping(provider_id, instrument_id)
        return provider, (
            f"market:trade-tape:v1:{provider_id}:{instrument_id}:{mapping.mapping_version}:{limit}"
        )

    async def _mapping(self, provider_id: str, instrument_id: str):
        instrument = await self._catalog.get(instrument_id)
        if instrument is None:
            raise UnknownInstrumentMappingError(f"Unknown instrument '{instrument_id}'")
        mapping = await self._catalog.get_mapping(
            instrument_id, provider_id, datetime.now(timezone.utc)
        )
        if mapping is None:
            raise UnknownInstrumentMappingError("No effective Provider symbol mapping exists")
        return mapping

    async def _lock_for(self, cache_key: str) -> asyncio.Lock:
        async with self._locks_guard:
            return self._locks.setdefault(cache_key, asyncio.Lock())

    async def _acquire_with_short_wait(self, provider_id: str) -> None:
        for attempt in range(self._budget_retry_attempts):
            try:
                await self._limiter.acquire(provider_id)
                return
            except UpstreamRateLimitedError:
                if attempt == self._budget_retry_attempts - 1:
                    raise
                await asyncio.sleep(self._budget_retry_delay_seconds)

    async def _serve_last_valid_snapshot(
        self, current_cache_key: str, last_valid: CachedTradeTape
    ) -> TradeTapeSnapshot:
        snapshot = replace(
            last_valid.snapshot,
            snapshot_status=TradeTapeSnapshotStatus.LAST_VALID_SNAPSHOT,
        )
        await self._cache.set_trade_tape(
            current_cache_key,
            CachedTradeTape(snapshot=snapshot, created_at=datetime.now(timezone.utc)),
            self._current_ttl_seconds,
        )
        return snapshot
