"""Synchronize the current EastMoney A-share listing snapshot into PostgreSQL."""

from __future__ import annotations

import argparse
import asyncio
import os
import uuid
from datetime import datetime, timezone
from typing import Any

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
    try:
        import asyncpg
    except ImportError as exc:  # pragma: no cover - operational script
        raise RuntimeError("Install backend dependencies before running the catalog sync") from exc
    connection = await asyncpg.connect(args.database_url, command_timeout=30)
    try:
        effective_from = utc_day()
        await write_snapshot(connection, equities, effective_from)
        print(
            f"synchronized {len(equities)} A-share listings effective from "
            f"{effective_from.date().isoformat()}"
        )
    finally:
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
