"""Owned synthetic daily bars for an isolated, wall-clock Paper stability trial.

This never reads market prices. Initialize only a fresh loopback database named
xuntradeagent_paper_synthetic_<12 hex>. Run --seed once, then --follow. Historical
seed rows are not elapsed live-trial observations. Stop safely with Ctrl+C.
"""
import argparse
import asyncio
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
import re
from urllib.parse import urlsplit

import asyncpg

from scripts.register_sse_calendar import LEGACY_VERSION, LATEST_YEAR, reference_calendar, register
from platforms.data_hub.domain.canonical_market_bar import BarSource, CanonicalMarketBar
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import require_data_use, DataUse
from platforms.data_hub.adapters.repositories.postgres.market_ingestion_repository import PostgresMarketIngestionRepository
from platforms.shared.runtime.database import resolve_database_url

INSTRUMENT = 'EQUITY:CN.SSE:600519'
LABEL = '模拟数据 · 自有合成行情 · 仅 Paper 稳定性验证'
SOURCE = BarSource('parquet_replay', 'SYNTHETIC_PAPER_V1', 'synthetic-daily-v1', 'synthetic-daily-v1')
SYNTHETIC_STREAMS={INSTRUMENT:{'version':'owned-daily-600519-v1','base':'10','phase':'0'},
    'EQUITY:CN.SSE:600036':{'version':'owned-daily-600036-v1','base':'11.37','phase':'2'}}


def validate_target(url,*,allow_workflow=False):
    parsed = urlsplit(url)
    named=bool(re.fullmatch(r'/xuntradeagent_paper_synthetic_[0-9a-f]{12}',parsed.path))
    workflow=allow_workflow and bool(re.fullmatch(r'/xuntradeagent_test_[0-9a-f]{32}',parsed.path))
    if parsed.hostname not in {'localhost', '127.0.0.1'} or not (named or workflow):
        raise ValueError('Synthetic feed requires an explicit isolated loopback Paper database')
    return parsed.path[1:]


def closed_bars(now,*,instrument_id=INSTRUMENT, through=LATEST_YEAR):
    if now.tzinfo is None:
        raise ValueError('Use an aware authority clock')
    if instrument_id not in SYNTHETIC_STREAMS:raise ValueError('Unknown predeclared owned synthetic stream')
    reference = reference_calendar(through=through)
    if now >= reference['effective_to']:
        raise ValueError('Reviewed calendar expired; register a reviewed new version before continuing')
    rows = [row for row in reference['rows'] if row[4]]
    return generate_history(now,[(row[2],row[3]) for row in rows],instrument_id=instrument_id)


def generate_history(now,sessions,*,instrument_id=INSTRUMENT):
    """Deterministic recipe; callers must supply separately reviewed sessions."""
    if now.tzinfo is None or instrument_id not in SYNTHETIC_STREAMS:raise ValueError('Declared aware synthetic source required')
    bars = []
    for index, (opened, ended) in enumerate(sessions):
        if ended > now:
            break
        # Preserve the original stream's exact arithmetic and values. The second
        # stream is a separately predeclared technical fixture, never market data.
        price = Decimal(str(10 + index * .03 + math.sin(index / 8) * .4) if instrument_id==INSTRUMENT else
            str(11.37 + index * .03 + math.sin(index / 8 + 2) * .4)).quantize(Decimal('.01'))
        bars.append(CanonicalMarketBar(instrument_id, CanonicalTimeframe.D1, opened, ended,
            price, price + Decimal('.02'), price - Decimal('.02'), price,
            Decimal('1000000'), price * 1000000, 'CNY', 'LAST', 'SHARE', True, SOURCE))
    return tuple(bars)


async def initialize(connection):
    async with connection.transaction():
        await connection.execute("select pg_advisory_xact_lock(hashtextextended('synthetic-paper-init',0))")
        if await connection.fetchval("select to_regclass('core.synthetic_paper_trial')"):
            return await connection.fetchrow('select * from core.synthetic_paper_trial where singleton')
        if await connection.fetchval('select count(*) from trading.orders') or await connection.fetchval('select count(*) from market.ingestion_batches'):
            raise ValueError('Initialize only a fresh trial; existing orders or ingestion must be preserved')
        now = await connection.fetchval('select clock_timestamp()')
        bars = closed_bars(now)
        if len(bars) < 300:
            raise ValueError('Reviewed calendar has fewer than 300 closed seed sessions')
        profile = await resolve_profile(connection, 'parquet_replay', 'EQUITY')
        for use in (DataUse.FACTOR, DataUse.PAPER, DataUse.ORDER_INTENT):
            require_data_use('parquet_replay', use, profile=profile)
        await connection.execute("""insert into market.instruments(instrument_id,asset_class,venue_id,symbol,display_name,quote_currency,volume_unit)
            values($1,'EQUITY','CN.SSE','600519',$2,'CNY','SHARE') on conflict(instrument_id) do update set display_name=excluded.display_name""", INSTRUMENT, LABEL)
        await register(connection, (INSTRUMENT,), apply=True)
        await connection.execute("""create table core.synthetic_paper_trial(
            singleton boolean primary key check(singleton), database_name text not null,
            data_label text not null, started_at timestamptz not null, seed_end timestamptz not null,
            calendar_version text not null)""")
        await connection.execute("""insert into core.synthetic_paper_trial values(true,current_database(),$1,$2,$3,$4)""",
            LABEL, now, bars[-1].close_time, reference_calendar()['version'])
        return await connection.fetchrow('select * from core.synthetic_paper_trial where singleton')


async def emit(connection, writer, *, seed=False,instrument_id=INSTRUMENT,registered_calendar=False):
    marker = await connection.fetchrow('select * from core.synthetic_paper_trial where singleton')
    if (not marker or marker['database_name'] != await connection.fetchval('select current_database()')
            or marker['data_label'] != LABEL or marker['calendar_version'] not in {LEGACY_VERSION, reference_calendar()['version']}):
        raise ValueError('Trial identity or reviewed calendar changed')
    now = await connection.fetchval('select clock_timestamp()')
    if instrument_id not in SYNTHETIC_STREAMS:raise ValueError('Unknown predeclared owned synthetic stream')
    if registered_calendar or instrument_id!=INSTRUMENT:
        from platforms.data_hub.application.owned_synthetic_history import ensure_metadata,registered_history
        await ensure_metadata(connection,instrument_id)
    if registered_calendar:
        reference=await connection.fetchrow('''select c.* from market.instrument_trading_specs s join market.market_calendars c
            on c.calendar_id=s.market_calendar_id and c.version=s.market_calendar_version where s.instrument_id=$1
            and s.effective_from<=clock_timestamp() and (s.effective_to is null or s.effective_to>clock_timestamp())
            order by s.effective_from desc limit 1''',instrument_id)
        if reference is None:raise ValueError('Reviewed registered calendar required')
        sessions=await connection.fetch('''select open_at,close_at,is_trading_day from market.market_calendar_sessions
            where calendar_id=$1 and calendar_version=$2 order by trading_date,session_no limit 10001''',reference['calendar_id'],reference['version'])
        if len(sessions)>10000:raise ValueError('Registered calendar exceeds bounded history')
        calendar={'timezone':reference['timezone'],'effective_to':reference['effective_to'].isoformat() if reference['effective_to'] else None}
        bars=registered_history(now,sessions,calendar,instrument_id=instrument_id)
    else:
        # A pre-upgrade stream remains pinned until --registered-calendar
        # explicitly selects a registered, prefix-verified successor.
        through = 2026 if marker['calendar_version'] == LEGACY_VERSION else LATEST_YEAR
        bars = closed_bars(now,instrument_id=instrument_id,through=through)
    if seed:
        selected = tuple(bar for bar in bars if bar.close_time <= marker['seed_end'])[-300:]
    else:
        latest = await connection.fetchval("""select last_open_time from market.ingestion_watermarks
            where provider_id='parquet_replay' and instrument_id=$1 and timeframe='1d'""", instrument_id)
        if latest is None:
            raise ValueError('Seed must finish before follow mode')
        selected = tuple(bar for bar in bars if bar.close_time > marker['seed_end'] and bar.open_time > latest)[:1]
    batch = await writer.record_bars(asset_class=AssetClass.EQUITY, bars=selected)
    return {'data_label': LABEL,'instrument_id':instrument_id, 'checked_at': now.isoformat(), 'trial_started_at': marker['started_at'].isoformat(),
        'seed': seed, 'emitted_bars': len(selected), 'batch_id': batch,
        'last_close': selected[-1].close_time.isoformat() if selected else None,
        'state': 'EMITTED' if selected else 'WAITING_FOR_REAL_SESSION_CLOSE'}


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--initialize', action='store_true')
    action.add_argument('--seed', action='store_true')
    action.add_argument('--follow', action='store_true')
    parser.add_argument('--instruments',nargs='+',choices=tuple(SYNTHETIC_STREAMS),default=[INSTRUMENT])
    parser.add_argument('--registered-calendar',action='store_true')
    parser.add_argument('--owned-workflow',action='store_true',help='Allow the explicitly owned, marked loopback workflow lab')
    args = parser.parse_args()
    url = resolve_database_url(); validate_target(url,allow_workflow=args.owned_workflow)
    connection = await asyncpg.connect(url, command_timeout=10)
    writer = PostgresMarketIngestionRepository(url)
    try:
        if args.initialize:
            result = dict(await initialize(connection))
            print(json.dumps(result, default=str, ensure_ascii=False), flush=True)
            return
        while True:
            try:
                for instrument_id in dict.fromkeys(args.instruments):
                    result = await emit(connection, writer, seed=args.seed,instrument_id=instrument_id,registered_calendar=args.registered_calendar)
                    print(json.dumps(result, ensure_ascii=False), flush=True)
            except Exception as error:
                # Do not print connection strings, market bodies, or exception messages.
                print(json.dumps({'state': 'FAILED', 'data_label': LABEL, 'error_class': type(error).__name__,
                    'checked_at': datetime.now(timezone.utc).isoformat()}), flush=True)
                raise SystemExit(1) from None
            if args.seed:
                return
            await asyncio.sleep(30)
    finally:
        await writer.close(); await connection.close()


if __name__ == '__main__':
    asyncio.run(main())
