from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

from platforms.data_hub.domain.watchlist import (
    WatchlistEntry,
    WatchlistGroup,
    WatchlistMarketScope,
)
from platforms.data_hub.domain.instrument import AssetClass


class PostgresWatchlistRepository:
    """PostgreSQL persistence for a local, pre-authentication watchlist."""

    def __init__(self, database_url: str) -> None:
        self._database_url = database_url
        self._pool: Any | None = None
        self._pool_guard = asyncio.Lock()

    async def list_entries(self, owner_id: str) -> list[WatchlistEntry]:
        pool = await self._get_pool()
        records = await pool.fetch(
            """
            select owner_id, instrument_id, provider_id, sort_order, added_at, group_id
              from local_watchlist_items
             where owner_id = $1
             order by sort_order, added_at, instrument_id
            """,
            owner_id,
        )
        return [self._entry_from_record(record) for record in records]

    async def add_entry(
        self, owner_id: str, instrument_id: str, provider_id: str
    ) -> WatchlistEntry:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                # Keep independently added symbols from claiming the same sort slot.
                await connection.execute("select pg_advisory_xact_lock(hashtext($1))", owner_id)
                record = await connection.fetchrow(
                    """
                    insert into local_watchlist_items (owner_id, instrument_id, provider_id, sort_order)
                    values (
                        $1,
                        $2,
                        $3,
                        (select coalesce(max(sort_order), 0) + 1
                           from local_watchlist_items
                          where owner_id = $1)
                    )
                    on conflict (owner_id, instrument_id) do update
                        set provider_id = excluded.provider_id
                    returning owner_id, instrument_id, provider_id, sort_order, added_at, group_id
                    """,
                    owner_id,
                    instrument_id,
                    provider_id,
                )
        return self._entry_from_record(record)

    async def remove_entry(self, owner_id: str, instrument_id: str) -> bool:
        pool = await self._get_pool()
        result = await pool.execute(
            "delete from local_watchlist_items where owner_id = $1 and instrument_id = $2",
            owner_id,
            instrument_id,
        )
        return result == "DELETE 1"

    async def set_entry_group(
        self, owner_id: str, instrument_id: str, group_id: str | None
    ) -> bool:
        pool = await self._get_pool()
        if group_id is None:
            result = await pool.execute(
                """
                update local_watchlist_items
                   set group_id = null
                 where owner_id = $1 and instrument_id = $2
                """,
                owner_id,
                instrument_id,
            )
        else:
            result = await pool.execute(
                """
                update local_watchlist_items as item
                   set group_id = $3
                 where item.owner_id = $1
                   and item.instrument_id = $2
                   and exists (
                       select 1
                         from local_watchlist_groups as watchlist_group
                        where watchlist_group.owner_id = $1
                          and watchlist_group.group_id = $3
                   )
                """,
                owner_id,
                instrument_id,
                group_id,
            )
        return result == "UPDATE 1"

    async def list_groups(self, owner_id: str) -> list[WatchlistGroup]:
        pool = await self._get_pool()
        records = await pool.fetch(
            """
            select group_id, owner_id, name, asset_class, market_scope, sort_order, created_at, updated_at
              from local_watchlist_groups
             where owner_id = $1
             order by sort_order, created_at, group_id
            """,
            owner_id,
        )
        return [self._group_from_record(record) for record in records]

    async def create_group(
        self,
        owner_id: str,
        group_id: str,
        name: str,
        asset_class: AssetClass,
        market_scope: WatchlistMarketScope,
    ) -> WatchlistGroup:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute("select pg_advisory_xact_lock(hashtext($1))", owner_id)
                record = await connection.fetchrow(
                    """
                    insert into local_watchlist_groups (group_id, owner_id, name, asset_class, market_scope, sort_order)
                    values (
                        $1,
                        $2,
                        $3,
                        $4,
                        $5,
                        (select coalesce(max(sort_order), 0) + 1
                           from local_watchlist_groups
                          where owner_id = $2)
                    )
                    returning group_id, owner_id, name, asset_class, market_scope, sort_order, created_at, updated_at
                    """,
                    group_id,
                    owner_id,
                    name,
                    asset_class.value,
                    market_scope.value,
                )
        return self._group_from_record(record)

    async def rename_group(
        self, owner_id: str, group_id: str, name: str
    ) -> WatchlistGroup | None:
        pool = await self._get_pool()
        record = await pool.fetchrow(
            """
            update local_watchlist_groups
               set name = $3, updated_at = now()
             where owner_id = $1 and group_id = $2
            returning group_id, owner_id, name, asset_class, market_scope, sort_order, created_at, updated_at
            """,
            owner_id,
            group_id,
            name,
        )
        return self._group_from_record(record) if record is not None else None

    async def delete_group(self, owner_id: str, group_id: str) -> bool:
        pool = await self._get_pool()
        result = await pool.execute(
            "delete from local_watchlist_groups where owner_id = $1 and group_id = $2",
            owner_id,
            group_id,
        )
        return result == "DELETE 1"

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._pool_guard:
            if self._pool is None:
                try:
                    import asyncpg
                except ImportError as exc:  # pragma: no cover - deployment dependency
                    raise RuntimeError("Install asyncpg to use WATCHLIST_BACKEND=postgres") from exc
                self._pool = await asyncpg.create_pool(
                    self._database_url,
                    min_size=1,
                    max_size=3,
                    command_timeout=5,
                )
        return self._pool

    @staticmethod
    def _entry_from_record(record: Any) -> WatchlistEntry:
        return WatchlistEntry(
            owner_id=record["owner_id"],
            instrument_id=record["instrument_id"],
            provider_id=record["provider_id"],
            sort_order=record["sort_order"],
            added_at=record["added_at"],
            group_id=str(record["group_id"]) if record["group_id"] is not None else None,
        )

    @staticmethod
    def _group_from_record(record: Any) -> WatchlistGroup:
        return WatchlistGroup(
            group_id=str(record["group_id"]),
            owner_id=record["owner_id"],
            name=record["name"],
            asset_class=AssetClass(record["asset_class"]) if record["asset_class"] is not None else None,
            market_scope=(
                WatchlistMarketScope(record["market_scope"])
                if record["market_scope"] is not None
                else None
            ),
            sort_order=record["sort_order"],
            created_at=record["created_at"],
            updated_at=record["updated_at"],
        )
