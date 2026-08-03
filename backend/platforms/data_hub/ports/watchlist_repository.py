from __future__ import annotations

from typing import Protocol

from platforms.data_hub.domain.watchlist import WatchlistEntry


class WatchlistRepository(Protocol):
    async def list_entries(self, owner_id: str) -> list[WatchlistEntry]: ...

    async def add_entry(
        self, owner_id: str, instrument_id: str, provider_id: str
    ) -> WatchlistEntry: ...

    async def remove_entry(self, owner_id: str, instrument_id: str) -> bool: ...

    async def close(self) -> None: ...
