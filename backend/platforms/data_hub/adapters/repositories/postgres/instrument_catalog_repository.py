from __future__ import annotations

import asyncio
import os
import re
import unicodedata
from datetime import datetime
from typing import Any
from uuid import uuid4

from platforms.data_hub.domain.instrument import AssetClass, Instrument
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository


def _search_terms(query: str, provider_id: str) -> tuple[str, str | None]:
    needle = unicodedata.normalize("NFKC", query).strip()
    if provider_id == "eastmoney_public":
        match = re.fullmatch(r"(?:(SH|SZ|BJ)([0-9]{6})|([0-9]{6})\.(SH|SZ|BJ))", needle.upper())
        if match:
            exchange = match[1] or match[4]
            return match[2] or match[3], {"SH": "CN.SSE", "SZ": "CN.SZSE", "BJ": "CN.BSE"}[exchange]
    return needle, None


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
        needle, venue = _search_terms(query, provider_id)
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
               and ($4::text is null or (i.venue_id = $4 and i.symbol = $3))
               and (
                    i.symbol ilike '%' || $3 || '%'
                    or replace(normalize(i.display_name, NFKC), ' ', '')
                         ilike '%' || replace($3, ' ', '') || '%'
                    or i.instrument_id ilike '%' || $3 || '%'
               )
             order by i.instrument_id
             limit 50
            """,
            provider_id,
            asset_class.value if asset_class is not None else None,
            needle,
            venue,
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

    async def upsert_public_instrument_mapping(
        self,
        instrument: Instrument,
        mapping: SymbolMapping,
    ) -> None:
        """Persist a discovered display-only instrument for local watchlists.

        Public-web symbols are discovered at query time, but local watchlist
        rows deliberately retain a foreign key to reference instruments.  This
        bounded, idempotent registration bridges those two responsibilities
        without turning market bars into persistent data.
        """
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute(
                    """
                    insert into instruments (
                        instrument_id, asset_class, venue_id, symbol,
                        display_name, quote_currency, volume_unit
                    )
                    values ($1, $2, $3, $4, $5, $6, $7)
                    on conflict (instrument_id) do update
                        set display_name = excluded.display_name,
                            quote_currency = excluded.quote_currency,
                            volume_unit = excluded.volume_unit
                    """,
                    instrument.instrument_id,
                    instrument.asset_class.value,
                    instrument.venue_id,
                    instrument.symbol,
                    instrument.display_name,
                    instrument.quote_currency,
                    instrument.volume_unit,
                )
                await connection.execute(
                    """
                    insert into symbol_mappings (
                        mapping_id, provider_id, provider_symbol, provider_contract,
                        instrument_id, mapping_version, effective_from, effective_to
                    )
                    values ($1, $2, $3, $4, $5, $6, $7, $8)
                    on conflict (provider_id, provider_symbol, mapping_version, effective_from)
                    do update set instrument_id = excluded.instrument_id,
                                  provider_contract = excluded.provider_contract,
                                  effective_to = excluded.effective_to
                    """,
                    str(uuid4()),
                    mapping.provider_id,
                    mapping.provider_symbol,
                    mapping.provider_contract,
                    mapping.instrument_id,
                    mapping.mapping_version,
                    mapping.effective_from,
                    mapping.effective_to,
                )
                # Canonical ingestion references the market schema; keep the compatibility
                # catalog and its canonical counterpart in the same registration transaction.
                if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
                    await connection.execute('''insert into market.instruments(instrument_id,asset_class,venue_id,symbol,display_name,quote_currency,volume_unit)
                    select instrument_id,asset_class,venue_id,symbol,display_name,quote_currency,volume_unit from public.instruments
                    where instrument_id=$1 on conflict(instrument_id) do update set display_name=excluded.display_name,
                    quote_currency=excluded.quote_currency,volume_unit=excluded.volume_unit''',instrument.instrument_id)
                    await connection.execute('''insert into market.symbol_mappings(mapping_id,provider_id,provider_symbol,provider_contract,instrument_id,mapping_version,effective_from,effective_to,mapping_reason)
                    values($1::uuid,$2,$3,$4,$5,$6,$7,$8,'PUBLIC_WEB_DISCOVERY')
                    on conflict(provider_id,provider_symbol,mapping_version,effective_from) do update set
                    instrument_id=excluded.instrument_id,provider_contract=excluded.provider_contract,effective_to=excluded.effective_to''',
                    str(uuid4()),mapping.provider_id,mapping.provider_symbol,mapping.provider_contract,mapping.instrument_id,
                    mapping.mapping_version,mapping.effective_from,mapping.effective_to)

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
