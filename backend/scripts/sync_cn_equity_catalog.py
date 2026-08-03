"""Synchronize the current EastMoney A-share listing snapshot into PostgreSQL."""

from __future__ import annotations

import argparse
import asyncio
import csv
import io
import os
import shutil
import subprocess
import uuid
from datetime import datetime, timezone
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from platforms.data_hub.adapters.providers.eastmoney_public.listed_equities import (
    EastMoneyListedEquitiesClient,
    ListedEquity,
)

DEFAULT_DATABASE_URL = (
    "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent"
)
PROVIDER_ID = "eastmoney_public"
MAPPING_NAMESPACE = uuid.UUID("19791ad4-3c9b-41b6-9a58-2963c4aebb53")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database-url",
        default=os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
    )
    parser.add_argument(
        "--minimum-instruments",
        type=int,
        default=3_000,
        help=(
            "Abort before writing if fewer valid A-share listings were fetched "
            "(default: 3000)."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and validate the snapshot without writing it.",
    )
    parser.add_argument(
        "--psql",
        action="store_true",
        help="Write through a local psql executable instead of the asyncpg driver.",
    )
    return parser.parse_args()


def utc_day() -> datetime:
    now = datetime.now(timezone.utc)
    return now.replace(hour=0, minute=0, second=0, microsecond=0)


async def ensure_reference_data(connection: Any) -> None:
    try:
        calendar = await connection.fetchval(
            "select 1 from market_calendars where calendar_id = 'CN.EQUITY.REGULAR.V1'"
        )
    except Exception as exc:  # pragma: no cover - operational database error path
        raise RuntimeError(
            "PostgreSQL reference schema is missing; run 'python -m scripts.migrate' first"
        ) from exc
    if calendar != 1:
        raise RuntimeError(
            "CN.EQUITY.REGULAR.V1 is missing; run 'python -m scripts.migrate' first"
        )


async def write_snapshot(
    connection: Any,
    equities: list[ListedEquity],
    effective_from: datetime,
) -> None:
    mapping_version = f"eastmoney-cn-equity-{effective_from:%Y%m%d}"
    instruments = [
        (
            equity.instrument_id,
            "EQUITY",
            equity.venue_id,
            equity.symbol,
            equity.display_name,
            "CNY",
            "SHARE",
        )
        for equity in equities
    ]
    mappings = [
        (
            uuid.uuid5(
                MAPPING_NAMESPACE,
                f"{mapping_version}:{equity.provider_symbol}",
            ),
            PROVIDER_ID,
            equity.provider_symbol,
            equity.instrument_id,
            mapping_version,
            effective_from,
        )
        for equity in equities
    ]
    specifications = [
        (
            equity.instrument_id,
            "cn-equity-v1",
            effective_from,
            "SHARE",
            "CN.EQUITY.REGULAR.V1",
        )
        for equity in equities
    ]
    provider_symbols = [equity.provider_symbol for equity in equities]
    if len(provider_symbols) != len(set(provider_symbols)):
        raise RuntimeError("EastMoney snapshot contains duplicate provider symbols")
    async with connection.transaction():
        await ensure_reference_data(connection)
        await connection.executemany(
            """
            insert into instruments (
                instrument_id, asset_class, venue_id, symbol, display_name,
                quote_currency, volume_unit
            ) values ($1, $2, $3, $4, $5, $6, $7)
            on conflict (instrument_id) do update set
                asset_class = excluded.asset_class,
                venue_id = excluded.venue_id,
                symbol = excluded.symbol,
                display_name = excluded.display_name,
                quote_currency = excluded.quote_currency,
                volume_unit = excluded.volume_unit
            """,
            instruments,
        )
        await connection.execute(
            """
            update symbol_mappings sm
               set effective_to = $1
              from instruments i
             where sm.instrument_id = i.instrument_id
               and sm.provider_id = $2
               and sm.effective_to is null
               and sm.effective_from < $1
               and i.asset_class = 'EQUITY'
               and i.venue_id in ('CN.SSE', 'CN.SZSE', 'CN.BSE')
            """,
            effective_from,
            PROVIDER_ID,
        )
        await connection.executemany(
            """
            insert into symbol_mappings (
                mapping_id, provider_id, provider_symbol, provider_contract, instrument_id,
                mapping_version, effective_from, effective_to
            ) values ($1, $2, $3, null, $4, $5, $6, null)
            on conflict (provider_id, provider_symbol, mapping_version, effective_from)
            do update set
                instrument_id = excluded.instrument_id,
                effective_to = null
            """,
            mappings,
        )
        await connection.executemany(
            """
            insert into instrument_trading_specs (
                instrument_id, spec_version, effective_from, effective_to,
                quantity_unit, price_increment, market_calendar_id
            ) values ($1, $2, $3, null, $4, 0.01, $5)
            on conflict (instrument_id, spec_version) do update set
                effective_from = excluded.effective_from,
                effective_to = null,
                quantity_unit = excluded.quantity_unit,
                price_increment = excluded.price_increment,
                market_calendar_id = excluded.market_calendar_id
            """,
            specifications,
        )


def write_snapshot_via_psql(
    database_url: str,
    equities: list[ListedEquity],
    effective_from: datetime,
) -> None:
    """Use PostgreSQL's COPY protocol through psql when a Python driver is unavailable."""

    psql_path = shutil.which("psql")
    if psql_path is None:
        raise RuntimeError("The --psql mode requires a psql executable on PATH")
    command, environment = psql_command(database_url, psql_path)
    mapping_version = f"eastmoney-cn-equity-{effective_from:%Y%m%d}"
    payload = psql_copy_payload(equities, mapping_version, effective_from)
    script = psql_sync_script(payload)
    result = subprocess.run(
        command,
        input=script,
        text=True,
        encoding="utf-8",
        capture_output=True,
        env=environment,
        check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip() or "unknown psql error"
        raise RuntimeError(f"psql catalog sync failed: {detail}")


def psql_command(database_url: str, psql_path: str) -> tuple[list[str], dict[str, str]]:
    parsed = urlparse(database_url)
    if parsed.scheme not in {"postgres", "postgresql"} or not parsed.hostname or not parsed.path:
        raise ValueError("--psql requires a PostgreSQL URL with host and database name")
    environment = os.environ.copy()
    if parsed.password is not None:
        environment["PGPASSWORD"] = unquote(parsed.password)
    sslmode = parse_qs(parsed.query).get("sslmode", [None])[0]
    if sslmode is not None:
        environment["PGSSLMODE"] = sslmode
    command = [
        psql_path,
        "-X",
        "-v",
        "ON_ERROR_STOP=1",
        "-h",
        parsed.hostname,
        "-p",
        str(parsed.port or 5432),
        "-U",
        unquote(parsed.username or ""),
        "-d",
        unquote(parsed.path.lstrip("/")),
    ]
    return command, environment


def psql_copy_payload(
    equities: list[ListedEquity],
    mapping_version: str,
    effective_from: datetime,
) -> str:
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    for equity in equities:
        writer.writerow(
            (
                equity.instrument_id,
                "EQUITY",
                equity.venue_id,
                equity.symbol,
                equity.display_name,
                "CNY",
                "SHARE",
                str(uuid.uuid5(MAPPING_NAMESPACE, f"{mapping_version}:{equity.provider_symbol}")),
                PROVIDER_ID,
                equity.provider_symbol,
                mapping_version,
                effective_from.isoformat(),
                "cn-equity-v1",
            )
        )
    return output.getvalue()


def psql_sync_script(payload: str) -> str:
    return """
begin;
do $$
begin
    if not exists (
        select 1 from market_calendars where calendar_id = 'CN.EQUITY.REGULAR.V1'
    ) then
        raise exception 'CN.EQUITY.REGULAR.V1 is missing; run migrations first';
    end if;
end $$;
create temporary table staged_cn_equity_catalog (
    instrument_id text not null,
    asset_class text not null,
    venue_id text not null,
    symbol text not null,
    display_name text not null,
    quote_currency char(3) not null,
    volume_unit text not null,
    mapping_id uuid not null,
    provider_id text not null,
    provider_symbol text not null,
    mapping_version text not null,
    effective_from timestamptz not null,
    spec_version text not null
) on commit drop;
copy staged_cn_equity_catalog from stdin with (format csv);
""" + payload.rstrip("\n") + r"""
\.
insert into instruments (
    instrument_id, asset_class, venue_id, symbol, display_name, quote_currency, volume_unit
)
select instrument_id, asset_class, venue_id, symbol, display_name, quote_currency, volume_unit
  from staged_cn_equity_catalog
on conflict (instrument_id) do update set
    asset_class = excluded.asset_class,
    venue_id = excluded.venue_id,
    symbol = excluded.symbol,
    display_name = excluded.display_name,
    quote_currency = excluded.quote_currency,
    volume_unit = excluded.volume_unit;
update symbol_mappings sm
   set effective_to = snapshot.effective_from
  from instruments i,
       (select max(effective_from) as effective_from from staged_cn_equity_catalog) snapshot
 where sm.instrument_id = i.instrument_id
   and sm.provider_id = 'eastmoney_public'
   and sm.effective_to is null
   and sm.effective_from < snapshot.effective_from
   and i.asset_class = 'EQUITY'
   and i.venue_id in ('CN.SSE', 'CN.SZSE', 'CN.BSE');
insert into symbol_mappings (
    mapping_id, provider_id, provider_symbol, provider_contract, instrument_id,
    mapping_version, effective_from, effective_to
)
select mapping_id, provider_id, provider_symbol, null, instrument_id,
       mapping_version, effective_from, null
  from staged_cn_equity_catalog
on conflict (provider_id, provider_symbol, mapping_version, effective_from) do update set
    instrument_id = excluded.instrument_id,
    effective_to = null;
insert into instrument_trading_specs (
    instrument_id, spec_version, effective_from, effective_to,
    quantity_unit, price_increment, market_calendar_id
)
select instrument_id, spec_version, effective_from, null,
       'SHARE', 0.01, 'CN.EQUITY.REGULAR.V1'
  from staged_cn_equity_catalog
on conflict (instrument_id, spec_version) do update set
    effective_from = excluded.effective_from,
    effective_to = null,
    quantity_unit = excluded.quantity_unit,
    price_increment = excluded.price_increment,
    market_calendar_id = excluded.market_calendar_id;
commit;
"""


async def main() -> None:
    args = parse_args()
    if args.minimum_instruments < 1:
        raise ValueError("--minimum-instruments must be positive")
    equities = await EastMoneyListedEquitiesClient().fetch_all()
    if len(equities) < args.minimum_instruments:
        raise RuntimeError(
            f"Fetched only {len(equities)} valid A-share listings; required at least "
            f"{args.minimum_instruments}."
        )
    venues = ("CN.SSE", "CN.SZSE", "CN.BSE")
    counts = {
        venue: sum(equity.venue_id == venue for equity in equities)
        for venue in venues
    }
    print(f"validated {len(equities)} A-share listings: {counts}")
    if args.dry_run:
        return
    effective_from = utc_day()
    if args.psql:
        await asyncio.to_thread(
            write_snapshot_via_psql,
            args.database_url,
            equities,
            effective_from,
        )
        print(
            f"synchronized {len(equities)} A-share listings effective from "
            f"{effective_from.date().isoformat()}"
        )
        return
    try:
        import asyncpg
    except ImportError as exc:  # pragma: no cover - operational script
        raise RuntimeError("Install backend dependencies before running the catalog sync") from exc
    connection = await asyncpg.connect(args.database_url, command_timeout=30)
    try:
        await write_snapshot(connection, equities, effective_from)
        print(
            f"synchronized {len(equities)} A-share listings effective from "
            f"{effective_from.date().isoformat()}"
        )
    finally:
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
