from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

from platforms.data_hub.domain.watchlist import WatchlistEntry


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
            select owner_id, instrument_id, provider_id, sort_order, added_at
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
                    returning owner_id, instrument_id, provider_id, sort_order, added_at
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
        )
