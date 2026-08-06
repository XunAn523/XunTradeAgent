from __future__ import annotations

from platforms.data_hub.adapters.repositories.in_memory_watchlist_repository import (
    InMemoryWatchlistRepository,
)
from platforms.data_hub.domain.watchlist import (
    LOCAL_WATCHLIST_OWNER_ID,
    WatchlistMarketScope,
)
from platforms.data_hub.domain.instrument import AssetClass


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
    group = await repository.create_group(
        LOCAL_WATCHLIST_OWNER_ID,
        "e9cfb563-1f4d-4b9a-bf67-5d10a1a9392e",
        "成长科技",
        AssetClass.EQUITY,
        WatchlistMarketScope.CN_A_SHARE,
    )
    assert group.sort_order == 1
    assert await repository.set_entry_group(
        LOCAL_WATCHLIST_OWNER_ID,
        added.instrument_id,
        group.group_id,
    )
    assert (await repository.list_entries(LOCAL_WATCHLIST_OWNER_ID))[-1].group_id == group.group_id
    renamed = await repository.rename_group(
        LOCAL_WATCHLIST_OWNER_ID,
        group.group_id,
        "高成长",
    )
    assert renamed is not None
    assert renamed.name == "高成长"
    assert await repository.delete_group(LOCAL_WATCHLIST_OWNER_ID, group.group_id)
    assert (await repository.list_entries(LOCAL_WATCHLIST_OWNER_ID))[-1].group_id is None
    assert await repository.remove_entry(LOCAL_WATCHLIST_OWNER_ID, added.instrument_id)
    assert not await repository.remove_entry(LOCAL_WATCHLIST_OWNER_ID, added.instrument_id)
