from __future__ import annotations

from platforms.data_hub.adapters.repositories.in_memory_watchlist_repository import (
    InMemoryWatchlistRepository,
)
from platforms.data_hub.domain.watchlist import LOCAL_WATCHLIST_OWNER_ID


async def test_in_memory_watchlist_keeps_order_and_is_idempotent() -> None:
    repository = InMemoryWatchlistRepository()

    initial = await repository.list_entries(LOCAL_WATCHLIST_OWNER_ID)
    assert [entry.instrument_id for entry in initial] == [
        "EQUITY:CN.SSE:600519",
        "EQUITY:CN.SZSE:000001",
    ]

    added = await repository.add_entry(
        LOCAL_WATCHLIST_OWNER_ID,
        "EQUITY:CN.SSE:688449",
        "eastmoney_public",
    )
    duplicate = await repository.add_entry(
        LOCAL_WATCHLIST_OWNER_ID,
        "EQUITY:CN.SSE:688449",
        "eastmoney_public",
    )

    assert added == duplicate
    assert added.sort_order == 3
    assert await repository.remove_entry(LOCAL_WATCHLIST_OWNER_ID, added.instrument_id)
    assert not await repository.remove_entry(LOCAL_WATCHLIST_OWNER_ID, added.instrument_id)
