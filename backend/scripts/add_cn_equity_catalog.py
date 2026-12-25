"""Add a reviewed public A-share CSV to both catalogs without retiring existing symbols."""
from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import io
import re
import uuid
from collections import Counter
from pathlib import Path

from platforms.data_hub.adapters.providers.eastmoney_public.listed_equities import ListedEquity
from platforms.shared.runtime.database import resolve_database_url
from scripts.sync_cn_equity_catalog import MAPPING_NAMESPACE, PROVIDER_ID, ensure_reference_data

# Current listings only. Old Beijing identifiers and depositary receipts are not A-share aliases.
VENUES = {
    "CN.SSE": ("SSE", r"(?:60[0135]|688)[0-9]{3}"),
    "CN.SZSE": ("SZSE", r"(?:00[0-3]|30[0-2])[0-9]{3}"),
    "CN.BSE": ("CNINFO_QQ", r"920[0-9]{3}"),
}


def parse_catalog(data: bytes) -> list[tuple[ListedEquity, str]]:
    reader = csv.reader(io.StringIO(data.decode("utf-8-sig")), strict=True)
    if next(reader, None) != ["venue_id", "symbol", "display_name", "source"]:
        raise ValueError("Unexpected catalog header")
    rows = []
    seen = set()
    for venue, symbol, name, source in reader:
        rule = VENUES.get(venue)
        if not rule or rule[0] != source or not re.fullmatch(rule[1], symbol):
            raise ValueError(f"Invalid venue, source or A-share code on line {reader.line_num}")
        if not name.strip() or len(name) > 64 or "退" in name or not name.isprintable():
            raise ValueError(f"Invalid listing name on line {reader.line_num}")
        if symbol in seen:
            raise ValueError(f"Duplicate code on line {reader.line_num}")
        seen.add(symbol)
        rows.append((ListedEquity(venue, symbol, name.strip()), source))
    if len(rows) < 3000 or {row.venue_id for row, _ in rows} != set(VENUES):
        raise ValueError("Expected at least 3000 stocks and all three exchanges")
    return rows


async def merge(connection, rows: list[tuple[ListedEquity, str]], digest: str) -> dict[str, int]:
    """Use the caller's transaction, with a separate source label for new mappings."""
    if not connection.is_in_transaction():
        raise RuntimeError("Catalog import requires a transaction")
    await ensure_reference_data(connection)
    version = f"cn-public-{digest[:20]}"
    await connection.execute("""
        create temporary table cn_listing_stage (
            instrument_id text primary key, venue_id text, symbol text unique, display_name text,
            provider_symbol text unique, mapping_id uuid unique, source text
        ) on commit drop
    """)
    await connection.copy_records_to_table(
        "cn_listing_stage",
        records=[
            (e.instrument_id, e.venue_id, e.symbol, e.display_name, e.provider_symbol,
             uuid.uuid5(MAPPING_NAMESPACE, f"{version}:{e.provider_symbol}"), source)
            for e, source in rows
        ],
    )
    # The two schemas serve search and the unified data hub respectively. Do not replace
    # existing names (including synthetic labels), mappings, or approved trading specs.
    counts = {}
    for schema in ("public", "market"):
        await connection.execute(f"""
            lock table {schema}.instruments, {schema}.symbol_mappings,
                       {schema}.instrument_trading_specs in share row exclusive mode
        """)
        if await connection.fetchval(f"""
            select exists (
                select 1 from {schema}.symbol_mappings m
                join cn_listing_stage s on s.provider_symbol=m.provider_symbol
                where m.provider_id=$1 and (m.effective_to is null or m.effective_to>now())
                    and m.instrument_id<>s.instrument_id
                union all
                select 1 from {schema}.symbol_mappings m
                join cn_listing_stage s on s.instrument_id=m.instrument_id
                where m.provider_id=$1 and (m.effective_to is null or m.effective_to>now())
                    and m.provider_symbol<>s.provider_symbol
            )
        """, PROVIDER_ID):
            raise ValueError(f"Conflicting active mapping in {schema}")
        result = await connection.execute(f"""
            insert into {schema}.instruments
                (instrument_id, asset_class, venue_id, symbol, display_name, quote_currency, volume_unit)
            select instrument_id, 'EQUITY', venue_id, symbol, display_name, 'CNY', 'SHARE'
            from cn_listing_stage on conflict (instrument_id) do nothing
        """)
        counts[schema] = int(result.split()[-1])
        reason_column = ", mapping_reason" if schema == "market" else ""
        reason_value = ", 'PUBLIC_CATALOG:' || s.source" if schema == "market" else ""
        await connection.execute(f"""
            insert into {schema}.symbol_mappings
                (mapping_id, provider_id, provider_symbol, instrument_id, mapping_version,
                 effective_from{reason_column})
            select s.mapping_id, $1, s.provider_symbol, s.instrument_id, $2, now(){reason_value}
            from cn_listing_stage s
            where not exists (
                select 1 from {schema}.symbol_mappings m
                where m.provider_id=$1 and m.instrument_id=s.instrument_id
                  and (m.effective_to is null or m.effective_to>now())
            )
        """, PROVIDER_ID, version)
        await connection.execute(f"""
            insert into {schema}.instrument_trading_specs
                (instrument_id, spec_version, effective_from, quantity_unit,
                 price_increment, market_calendar_id)
            select instrument_id, 'cn-equity-v1', now(), 'SHARE', 0.01, 'CN.EQUITY.REGULAR.V1'
            from cn_listing_stage on conflict (instrument_id,spec_version) do nothing
        """)
        verified = await connection.fetchval(f"""
            select count(distinct s.instrument_id) from cn_listing_stage s
            join {schema}.instruments i using (instrument_id, venue_id, symbol)
            join {schema}.symbol_mappings m using (instrument_id, provider_symbol)
            join {schema}.instrument_trading_specs t using (instrument_id)
            where i.asset_class='EQUITY' and i.quote_currency='CNY' and i.volume_unit='SHARE'
              and m.provider_id=$1 and m.effective_from<=now()
              and (m.effective_to is null or m.effective_to>now())
              and t.spec_version='cn-equity-v1' and t.effective_from<=now()
              and (t.effective_to is null or t.effective_to>now())
        """, PROVIDER_ID)
        if verified != len(rows):
            raise ValueError(f"Incomplete catalog in {schema}")
    return counts


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--apply", action="store_true", help="Commit the validated transaction")
    args = parser.parse_args()
    data = args.csv.read_bytes()
    rows = parse_catalog(data)
    digest = hashlib.sha256(data).hexdigest()
    print("Validated", dict(Counter(e.venue_id for e, _ in rows)), digest)
    import asyncpg

    connection = await asyncpg.connect(resolve_database_url(), command_timeout=45)
    try:
        transaction = connection.transaction()
        await transaction.start()
        try:
            await connection.execute("set local lock_timeout='5s'")
            counts = await merge(connection, rows, digest)
        except BaseException:
            await transaction.rollback()
            raise
        if args.apply:
            await transaction.commit()
            print("Committed new instruments", counts)
        else:
            await transaction.rollback()
            print("Rolled back preview", counts)
    finally:
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
