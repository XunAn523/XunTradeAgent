from __future__ import annotations

from typing import Protocol

from platforms.data_hub.domain.watchlist import (
    WatchlistEntry,
    WatchlistGroup,
    WatchlistMarketScope,
)
from platforms.data_hub.domain.instrument import AssetClass


class WatchlistRepository(Protocol):
    async def list_entries(self, owner_id: str) -> list[WatchlistEntry]: ...

    async def add_entry(
        self, owner_id: str, instrument_id: str, provider_id: str
    ) -> WatchlistEntry: ...

    async def remove_entry(self, owner_id: str, instrument_id: str) -> bool: ...

    async def set_entry_group(
        self, owner_id: str, instrument_id: str, group_id: str | None
    ) -> bool: ...

    async def list_groups(self, owner_id: str) -> list[WatchlistGroup]: ...

    async def create_group(
        self,
        owner_id: str,
        group_id: str,
        name: str,
        asset_class: AssetClass,
        market_scope: WatchlistMarketScope,
    ) -> WatchlistGroup: ...

    async def rename_group(
        self, owner_id: str, group_id: str, name: str
    ) -> WatchlistGroup | None: ...

    async def delete_group(self, owner_id: str, group_id: str) -> bool: ...

    async def close(self) -> None: ...
