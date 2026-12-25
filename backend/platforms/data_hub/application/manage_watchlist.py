"""Manage and read a provider-neutral local watchlist."""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterable
from datetime import datetime, timezone
from typing import Any, cast
from uuid import UUID, uuid4
from platforms.shared.adapters.cache import RedisJsonCache

from platforms.data_hub.domain.instrument import Instrument
from platforms.data_hub.domain.watchlist import (
    LOCAL_WATCHLIST_OWNER_ID,
    WatchlistEntry,
    WatchlistGroup,
    WatchlistMarketScope,
    market_scope_for_instrument,
)
from platforms.data_hub.domain.watchlist_quote import WatchlistQuote
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository
from platforms.data_hub.ports.watchlist_repository import WatchlistRepository
from platforms.shared.kernel.errors import (
    UnknownInstrumentMappingError,
    WatchlistGroupNameConflictError,
    WatchlistGroupMarketScopeMismatchError,
    WatchlistGroupNotFoundError,
)


class ManageWatchlist:
    """Coordinates durable entries and cache-only display quotes.

    Public-web quote retrieval is intentionally exposed only through
    ``collect_quotes`` so HTTP read endpoints never turn into crawlers.
    """

    def __init__(
        self,
        repository: WatchlistRepository,
        catalog: InstrumentCatalogRepository,
        providers: DataSourceFactory,
    ) -> None:
        self._repository = repository
        self._catalog = catalog
        self._providers = providers
        self._quote_cache: dict[tuple[str, str], tuple[dict[str, str | None], float]] = {}
        self._quote_refresh_lock = asyncio.Lock()
        self._quote_cache_ttl_seconds = 2.0
        self._redis_quotes=RedisJsonCache.configured('watchlist-quotes')

    async def subscriptions(self):
        return await self._repository.list_entries(LOCAL_WATCHLIST_OWNER_ID)

    async def list_items(self) -> list[dict[str, object]]:
        entries = await self._repository.list_entries(LOCAL_WATCHLIST_OWNER_ID)
        resolved = await self._resolve_entries(entries)
        quotes = await self._cached_quotes(resolved)
        return [
            self._to_dict(entry, instrument, provider_symbol, quotes.get((entry.provider_id, provider_symbol)))
            for entry, instrument, provider_symbol in resolved
        ]

    async def collect_quotes(self) -> list[dict]:
        """Run one crawler-owned quote collection cycle and update the local cache."""

        entries = await self._repository.list_entries(LOCAL_WATCHLIST_OWNER_ID)
        return list((await self._load_quotes(await self._resolve_entries(entries))).values())

    async def add_item(self, instrument_id: str, provider_id: str) -> list[dict[str, object]]:
        instrument = await self._catalog.get(instrument_id)
        if instrument is None:
            raise UnknownInstrumentMappingError(f"Unknown instrument '{instrument_id}'")
        mapping = await self._catalog.get_mapping(
            instrument_id,
            provider_id,
            datetime.now(timezone.utc),
        )
        if mapping is None:
            raise UnknownInstrumentMappingError("No effective Provider symbol mapping exists")
        await self._repository.add_entry(LOCAL_WATCHLIST_OWNER_ID, instrument_id, provider_id)
        return await self.list_items()

    async def remove_item(self, instrument_id: str) -> list[dict[str, object]]:
        await self._repository.remove_entry(LOCAL_WATCHLIST_OWNER_ID, instrument_id)
        return await self.list_items()

    async def list_groups(self) -> list[dict[str, object]]:
        groups = await self._repository.list_groups(LOCAL_WATCHLIST_OWNER_ID)
        entries = await self._repository.list_entries(LOCAL_WATCHLIST_OWNER_ID)
        item_counts: dict[str, int] = defaultdict(int)
        for entry in entries:
            if entry.group_id is not None:
                item_counts[entry.group_id] += 1
        return [self._group_to_dict(group, item_counts[group.group_id]) for group in groups]

    async def create_group(
        self, name: str, market_scope: WatchlistMarketScope
    ) -> dict[str, object]:
        normalized_name = self._normalize_group_name(name)
        groups = await self._repository.list_groups(LOCAL_WATCHLIST_OWNER_ID)
        self._ensure_name_available(groups, normalized_name, market_scope=market_scope)
        group = await self._repository.create_group(
            LOCAL_WATCHLIST_OWNER_ID,
            str(uuid4()),
            normalized_name,
            market_scope.asset_class,
            market_scope,
        )
        return self._group_to_dict(group, 0)

    async def rename_group(self, group_id: str, name: str) -> dict[str, object]:
        normalized_group_id = self._normalize_group_id(group_id)
        normalized_name = self._normalize_group_name(name)
        groups = await self._repository.list_groups(LOCAL_WATCHLIST_OWNER_ID)
        existing = next((group for group in groups if group.group_id == normalized_group_id), None)
        if existing is None:
            raise WatchlistGroupNotFoundError("Watchlist group does not exist")
        self._ensure_name_available(
            groups,
            normalized_name,
            market_scope=existing.market_scope,
            excluded_group_id=normalized_group_id,
        )
        renamed = await self._repository.rename_group(
            LOCAL_WATCHLIST_OWNER_ID,
            normalized_group_id,
            normalized_name,
        )
        if renamed is None:  # Defensive: the group could be deleted concurrently.
            raise WatchlistGroupNotFoundError("Watchlist group does not exist")
        count = sum(1 for entry in await self._repository.list_entries(LOCAL_WATCHLIST_OWNER_ID) if entry.group_id == renamed.group_id)
        return self._group_to_dict(renamed, count)

    async def delete_group(self, group_id: str) -> list[dict[str, object]]:
        normalized_group_id = self._normalize_group_id(group_id)
        if not await self._repository.delete_group(LOCAL_WATCHLIST_OWNER_ID, normalized_group_id):
            raise WatchlistGroupNotFoundError("Watchlist group does not exist")
        return await self.list_groups()

    async def set_item_group(
        self, instrument_id: str, group_id: str | None
    ) -> list[dict[str, object]]:
        normalized_group_id = (
            self._normalize_group_id(group_id) if group_id is not None else None
        )
        if normalized_group_id is not None:
            groups = await self._repository.list_groups(LOCAL_WATCHLIST_OWNER_ID)
            group = next((item for item in groups if item.group_id == normalized_group_id), None)
            if group is None:
                raise WatchlistGroupNotFoundError("Watchlist group does not exist")
            instrument = await self._catalog.get(instrument_id)
            if instrument is None:
                raise UnknownInstrumentMappingError(f"Unknown watchlist item '{instrument_id}'")
            if group.market_scope is not None:
                if group.market_scope != market_scope_for_instrument(instrument):
                    raise WatchlistGroupMarketScopeMismatchError(
                        "Watchlist group belongs to a different market"
                    )
            elif group.asset_class is not None and group.asset_class != instrument.asset_class:
                raise WatchlistGroupMarketScopeMismatchError(
                    "Watchlist group belongs to a different asset class"
                )
        if not await self._repository.set_entry_group(
            LOCAL_WATCHLIST_OWNER_ID,
            instrument_id,
            normalized_group_id,
        ):
            raise UnknownInstrumentMappingError(f"Unknown watchlist item '{instrument_id}'")
        return await self.list_items()

    async def _resolve_entries(
        self, entries: Iterable[WatchlistEntry]
    ) -> list[tuple[WatchlistEntry, Instrument, str]]:
        resolved: list[tuple[WatchlistEntry, Instrument, str]] = []
        as_of = datetime.now(timezone.utc)
        for entry in entries:
            instrument = await self._catalog.get(entry.instrument_id)
            if instrument is None:
                continue
            mapping = await self._catalog.get_mapping(entry.instrument_id, entry.provider_id, as_of)
            if mapping is None:
                resolved.append((entry, instrument, ""))
            else:
                resolved.append((entry, instrument, mapping.provider_symbol))
        return resolved

    async def _load_quotes(
        self, resolved: Iterable[tuple[WatchlistEntry, Instrument, str]]
    ) -> dict[tuple[str, str], dict[str, str | None]]:
        resolved = list(resolved)
        provider_symbols: dict[str, list[str]] = defaultdict(list)
        for entry, _, symbol in resolved:
            if symbol:
                provider_symbols[entry.provider_id].append(symbol)
        result: dict[tuple[str, str], dict[str, str | None]] = {}
        for provider_id, symbols in provider_symbols.items():
            provider = self._providers.create(provider_id)
            fetch_quotes = getattr(provider, "fetch_watchlist_quotes", None)
            if not callable(fetch_quotes):
                continue
            normalized_symbols = tuple(dict.fromkeys(symbols))
            cached = await self._fresh_quotes(provider_id, normalized_symbols)
            if cached is not None:
                result.update(cached)
                continue
            async with self._quote_refresh_lock:
                cached = await self._fresh_quotes(provider_id, normalized_symbols)
                if cached is not None:
                    result.update(cached)
                    continue
                fetched: dict[tuple[str, str], dict[str, str | None]] = {}
                for batch in _chunks(list(normalized_symbols), 12):
                    try:
                        quotes = await cast(
                            Callable[[tuple[str, ...]], Awaitable[tuple[WatchlistQuote, ...]]],
                            fetch_quotes,
                        )(batch)
                    except Exception:  # Quote failure must not hide persisted watchlist entries.
                        continue
                    for quote in quotes:
                        fetched[(provider_id, quote.provider_symbol)] = quote.to_dict()
                if provider_id == "eastmoney_public":
                    # Keep the subscription intact. Each returned quote carries
                    # its actual provider, including partial batch fallbacks.
                    missing = {entry.instrument_id: symbol for entry, _, symbol in resolved
                               if entry.provider_id == provider_id and symbol and (provider_id, symbol) not in fetched}
                    if missing and any(p.provider_id == "tencent_cn_public" for p in self._providers.list()):
                        alternate = self._providers.create("tencent_cn_public")
                        mapped = []
                        for instrument_id in missing:
                            link = await self._catalog.get_mapping(instrument_id, alternate.provider_id, datetime.now(timezone.utc))
                            if link:
                                mapped.append(link.provider_symbol)
                        for batch in _chunks(mapped, 12):
                            try:
                                quotes = await alternate.fetch_watchlist_quotes(batch)
                            except Exception:
                                continue
                            for quote in quotes:
                                if quote.instrument_id in missing:
                                    fetched[(provider_id, missing[quote.instrument_id])] = quote.to_dict()
                if fetched:
                    cached_at = time.monotonic()
                    for cache_key, quote in fetched.items():
                        if self._redis_quotes is not None:
                            await self._redis_quotes.set(cache_key,{'quote':quote,'fetched_at':time.time()},300)
                        else:self._quote_cache[cache_key] = (quote, cached_at)
                    result.update(fetched)
                else:
                    result.update(await self._stale_quotes(provider_id, normalized_symbols))
        return result

    async def _cached_quotes(
        self, resolved: Iterable[tuple[WatchlistEntry, Instrument, str]]
    ) -> dict[tuple[str, str], dict[str, str | None]]:
        """Return any known quote, including a stale one, without source I/O."""

        if self._redis_quotes is not None:
            result={}
            for entry,_,symbol in resolved:
                if symbol:
                    cached=await self._redis_quotes.get((entry.provider_id,symbol))
                    if cached is not None:result[(entry.provider_id,symbol)]=cached['quote']
            return result
        return {
            (entry.provider_id, symbol): cached[0]
            for entry, _, symbol in resolved
            if symbol and (cached := self._quote_cache.get((entry.provider_id, symbol))) is not None
        }

    async def _fresh_quotes(
        self, provider_id: str, symbols: tuple[str, ...]
    ) -> dict[tuple[str, str], dict[str, str | None]] | None:
        now = time.monotonic()
        quotes: dict[tuple[str, str], dict[str, str | None]] = {}
        for symbol in symbols:
            if self._redis_quotes is not None:
                cached=await self._redis_quotes.get((provider_id,symbol))
                if cached is None or not 0<=time.time()-cached['fetched_at']<=self._quote_cache_ttl_seconds:return None
                quotes[(provider_id,symbol)]=cached['quote']
                continue
            cached = self._quote_cache.get((provider_id, symbol))
            if cached is None or now - cached[1] > self._quote_cache_ttl_seconds:
                return None
            quotes[(provider_id, symbol)] = cached[0]
        return quotes

    async def _stale_quotes(
        self, provider_id: str, symbols: tuple[str, ...]
    ) -> dict[tuple[str, str], dict[str, str | None]]:
        if self._redis_quotes is not None:
            result={}
            for symbol in symbols:
                cached=await self._redis_quotes.get((provider_id,symbol))
                if cached is not None:result[(provider_id,symbol)]=cached['quote']
            return result
        return {
            (provider_id, symbol): cached[0]
            for symbol in symbols
            if (cached := self._quote_cache.get((provider_id, symbol))) is not None
        }

    async def close(self):
        if self._redis_quotes is not None:await self._redis_quotes.close()

    @staticmethod
    def _to_dict(
        entry: WatchlistEntry,
        instrument: Instrument,
        provider_symbol: str,
        quote: dict[str, str | None] | None,
    ) -> dict[str, object]:
        return {
            "instrument_id": instrument.instrument_id,
            "provider_id": entry.provider_id,
            "provider_symbol": provider_symbol or None,
            "asset_class": instrument.asset_class.value,
            "venue_id": instrument.venue_id,
            "symbol": instrument.symbol,
            "display_name": instrument.display_name,
            "quote_currency": instrument.quote_currency,
            "volume_unit": instrument.volume_unit,
            "sort_order": entry.sort_order,
            "added_at": entry.added_at.isoformat(),
            "group_id": entry.group_id,
            "quote": quote,
        }

    @staticmethod
    def _group_to_dict(group: WatchlistGroup, item_count: int) -> dict[str, object]:
        return {
            "group_id": group.group_id,
            "name": group.name,
            "asset_class": group.asset_class.value if group.asset_class is not None else None,
            "market_scope": group.market_scope.value if group.market_scope is not None else None,
            "sort_order": group.sort_order,
            "created_at": group.created_at.isoformat(),
            "updated_at": group.updated_at.isoformat(),
            "item_count": item_count,
        }

    @staticmethod
    def _normalize_group_name(name: str) -> str:
        normalized = name.strip()
        if not 1 <= len(normalized) <= 40:
            raise WatchlistGroupNameConflictError(
                "Watchlist group name must contain 1 to 40 characters"
            )
        return normalized

    @staticmethod
    def _normalize_group_id(group_id: str) -> str:
        try:
            return str(UUID(group_id))
        except (ValueError, AttributeError) as exc:
            raise WatchlistGroupNotFoundError("Watchlist group does not exist") from exc

    @staticmethod
    def _ensure_name_available(
        groups: Iterable[WatchlistGroup],
        name: str,
        *,
        market_scope: WatchlistMarketScope | None,
        excluded_group_id: str | None = None,
    ) -> None:
        normalized_key = name.casefold()
        if any(
            group.group_id != excluded_group_id
            and group.market_scope == market_scope
            and group.name.casefold() == normalized_key
            for group in groups
        ):
            raise WatchlistGroupNameConflictError("A watchlist group with this name already exists")


def _chunks(values: list[str], size: int) -> Iterable[tuple[str, ...]]:
    for start in range(0, len(values), size):
        yield tuple(values[start : start + size])
