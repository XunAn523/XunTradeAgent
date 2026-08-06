from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone

from platforms.data_hub.domain.watchlist import (
    DEFAULT_LOCAL_WATCHLIST,
    WatchlistEntry,
    WatchlistGroup,
    WatchlistMarketScope,
)
from platforms.data_hub.domain.instrument import AssetClass


class InMemoryWatchlistRepository:
    """Process-local fallback when PostgreSQL is not configured for development."""

    def __init__(self) -> None:
        now = datetime.now(timezone.utc)
        self._entries = [
            WatchlistEntry("local", instrument_id, provider_id, index, now)
            for index, (instrument_id, provider_id) in enumerate(DEFAULT_LOCAL_WATCHLIST, start=1)
        ]
        self._groups: list[WatchlistGroup] = []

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

    async def set_entry_group(
        self, owner_id: str, instrument_id: str, group_id: str | None
    ) -> bool:
        if group_id is not None and not any(
            group.owner_id == owner_id and group.group_id == group_id
            for group in self._groups
        ):
            return False
        for index, entry in enumerate(self._entries):
            if entry.owner_id == owner_id and entry.instrument_id == instrument_id:
                self._entries[index] = replace(entry, group_id=group_id)
                return True
        return False

    async def list_groups(self, owner_id: str) -> list[WatchlistGroup]:
        return sorted(
            (group for group in self._groups if group.owner_id == owner_id),
            key=lambda group: (group.sort_order, group.created_at, group.group_id),
        )

    async def create_group(
        self,
        owner_id: str,
        group_id: str,
        name: str,
        asset_class: AssetClass,
        market_scope: WatchlistMarketScope,
    ) -> WatchlistGroup:
        now = datetime.now(timezone.utc)
        group = WatchlistGroup(
            group_id=group_id,
            owner_id=owner_id,
            name=name,
            asset_class=asset_class,
            market_scope=market_scope,
            sort_order=max(
                (item.sort_order for item in self._groups if item.owner_id == owner_id),
                default=0,
            ) + 1,
            created_at=now,
            updated_at=now,
        )
        self._groups.append(group)
        return group

    async def rename_group(
        self, owner_id: str, group_id: str, name: str
    ) -> WatchlistGroup | None:
        for index, group in enumerate(self._groups):
            if group.owner_id == owner_id and group.group_id == group_id:
                renamed = replace(group, name=name, updated_at=datetime.now(timezone.utc))
                self._groups[index] = renamed
                return renamed
        return None

    async def delete_group(self, owner_id: str, group_id: str) -> bool:
        for index, group in enumerate(self._groups):
            if group.owner_id != owner_id or group.group_id != group_id:
                continue
            self._groups.pop(index)
            self._entries = [
                replace(entry, group_id=None)
                if entry.owner_id == owner_id and entry.group_id == group_id
                else entry
                for entry in self._entries
            ]
            return True
        return False

    async def close(self) -> None:
        return None
