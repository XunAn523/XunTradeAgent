"""Manage and read a provider-neutral local watchlist."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterable
from datetime import datetime, timezone
from typing import Any, cast

from platforms.data_hub.adapters.providers.eastmoney_public.watchlist import AshareWatchlistQuote
from platforms.data_hub.domain.instrument import Instrument
from platforms.data_hub.domain.watchlist import LOCAL_WATCHLIST_OWNER_ID, WatchlistEntry
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository
from platforms.data_hub.ports.watchlist_repository import WatchlistRepository
from platforms.shared.kernel.errors import UnknownInstrumentMappingError


class ManageWatchlist:
    """Coordinates durable entries, catalog mappings, and live display quotes."""

    def __init__(
        self,
        repository: WatchlistRepository,
        catalog: InstrumentCatalogRepository,
        providers: DataSourceFactory,
    ) -> None:
        self._repository = repository
        self._catalog = catalog
        self._providers = providers

    async def list_items(self) -> list[dict[str, object]]:
        entries = await self._repository.list_entries(LOCAL_WATCHLIST_OWNER_ID)
        resolved = await self._resolve_entries(entries)
        quotes = await self._load_quotes(resolved)
        return [
            self._to_dict(entry, instrument, provider_symbol, quotes.get((entry.provider_id, provider_symbol)))
            for entry, instrument, provider_symbol in resolved
        ]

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
            for batch in _chunks(symbols, 12):
                try:
                    quotes = await cast(
                        Callable[[tuple[str, ...]], Awaitable[tuple[AshareWatchlistQuote, ...]]],
                        fetch_quotes,
                    )(batch)
                except Exception:  # Quote failure must not hide persisted watchlist entries.
                    continue
                for quote in quotes:
                    result[(provider_id, quote.provider_symbol)] = quote.to_dict()
        return result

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
            "quote": quote,
        }


def _chunks(values: list[str], size: int) -> Iterable[tuple[str, ...]]:
    for start in range(0, len(values), size):
        yield tuple(values[start : start + size])
