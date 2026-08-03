from __future__ import annotations

from datetime import datetime, timezone

from platforms.data_hub.domain.watchlist import DEFAULT_LOCAL_WATCHLIST, WatchlistEntry


class InMemoryWatchlistRepository:
    """Process-local fallback when PostgreSQL is not configured for development."""

    def __init__(self) -> None:
        now = datetime.now(timezone.utc)
        self._entries = [
            WatchlistEntry("local", instrument_id, provider_id, index, now)
            for index, (instrument_id, provider_id) in enumerate(DEFAULT_LOCAL_WATCHLIST, start=1)
        ]

    async def list_entries(self, owner_id: str) -> list[WatchlistEntry]:
        return sorted(
            (entry for entry in self._entries if entry.owner_id == owner_id),
            key=lambda entry: (entry.sort_order, entry.added_at, entry.instrument_id),
        )

    async def add_entry(
        self, owner_id: str, instrument_id: str, provider_id: str
    ) -> WatchlistEntry:
        for entry in self._entries:
            if entry.owner_id == owner_id and entry.instrument_id == instrument_id:
                return entry
        next_order = max(
            (entry.sort_order for entry in self._entries if entry.owner_id == owner_id),
            default=0,
        ) + 1
        entry = WatchlistEntry(
            owner_id,
            instrument_id,
            provider_id,
            next_order,
            datetime.now(timezone.utc),
        )
        self._entries.append(entry)
        return entry

    async def remove_entry(self, owner_id: str, instrument_id: str) -> bool:
        for index, entry in enumerate(self._entries):
            if entry.owner_id == owner_id and entry.instrument_id == instrument_id:
                self._entries.pop(index)
                return True
        return False

    async def close(self) -> None:
        return None
