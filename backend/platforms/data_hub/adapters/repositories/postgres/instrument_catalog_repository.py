from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

from platforms.data_hub.domain.instrument import AssetClass, Instrument
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository


class PostgresInstrumentCatalogRepository(InstrumentCatalogRepository):
    """PostgreSQL authority for reviewed Instruments and Provider SymbolMappings only."""

    def __init__(self, database_url: str) -> None:
        self._database_url = database_url
        self._pool: Any | None = None
        self._pool_guard = asyncio.Lock()

    async def search(
        self,
        query: str,
        provider_id: str,
        asset_class: AssetClass | None = None,
    ) -> list[Instrument]:
        needle = query.strip()
        if not needle:
            return []
        pool = await self._get_pool()
        records = await pool.fetch(
            """
            select distinct i.instrument_id, i.asset_class, i.venue_id, i.symbol,
                   i.display_name, i.quote_currency, i.volume_unit
              from instruments i
              join symbol_mappings sm on sm.instrument_id = i.instrument_id
             where sm.provider_id = $1
               and sm.effective_from <= now()
               and (sm.effective_to is null or sm.effective_to > now())
               and ($2::text is null or i.asset_class = $2)
               and (
                    i.symbol ilike '%' || $3 || '%'
                    or i.display_name ilike '%' || $3 || '%'
                    or i.instrument_id ilike '%' || $3 || '%'
               )
             order by i.instrument_id
             limit 50
            """,
            provider_id,
            asset_class.value if asset_class is not None else None,
            needle,
        )
        return [self._instrument_from_record(record) for record in records]

    async def get(self, instrument_id: str) -> Instrument | None:
        pool = await self._get_pool()
        record = await pool.fetchrow(
            """
            select instrument_id, asset_class, venue_id, symbol,
                   display_name, quote_currency, volume_unit
              from instruments
             where instrument_id = $1
            """,
            instrument_id,
        )
        return self._instrument_from_record(record) if record is not None else None

    async def get_mapping(
        self,
        instrument_id: str,
        provider_id: str,
        as_of: datetime,
    ) -> SymbolMapping | None:
        pool = await self._get_pool()
        record = await pool.fetchrow(
            """
            select provider_id, provider_symbol, provider_contract, instrument_id,
                   mapping_version, effective_from, effective_to
              from symbol_mappings
             where instrument_id = $1
               and provider_id = $2
               and effective_from <= $3
               and (effective_to is null or effective_to > $3)
             order by effective_from desc
             limit 1
            """,
            instrument_id,
            provider_id,
            as_of,
        )
        if record is None:
            return None
        return SymbolMapping(
            provider_id=record["provider_id"],
            provider_symbol=record["provider_symbol"],
            provider_contract=record["provider_contract"],
            instrument_id=record["instrument_id"],
            mapping_version=record["mapping_version"],
            effective_from=record["effective_from"],
            effective_to=record["effective_to"],
        )

    async def fetch_calendar_row(self, instrument_id: str) -> Any | None:
        pool = await self._get_pool()
        return await pool.fetchrow(
            """
            select mc.calendar_id, mc.timezone, mc.sessions
              from instrument_trading_specs its
              join market_calendars mc on mc.calendar_id = its.market_calendar_id
             where its.instrument_id = $1
               and its.effective_from <= now()
               and (its.effective_to is null or its.effective_to > now())
             order by its.effective_from desc
             limit 1
            """,
            instrument_id,
        )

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
                    raise RuntimeError("Install asyncpg to use CATALOG_BACKEND=postgres") from exc
                self._pool = await asyncpg.create_pool(
                    self._database_url,
                    min_size=1,
                    max_size=5,
                    command_timeout=5,
                )
        return self._pool

    @staticmethod
    def _instrument_from_record(record: Any) -> Instrument:
        return Instrument(
            instrument_id=record["instrument_id"],
            asset_class=AssetClass(record["asset_class"]),
            venue_id=record["venue_id"],
            symbol=record["symbol"],
            display_name=record["display_name"],
            quote_currency=record["quote_currency"],
            volume_unit=record["volume_unit"],
        )
