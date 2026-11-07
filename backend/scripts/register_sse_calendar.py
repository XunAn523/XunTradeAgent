"""Plan or register the reviewed 2025/2026 SSE daily research calendar.

No data-use permission, order, or existing calendar/spec revision is modified.
Use --apply and explicit ordinary SSE instruments to append reference versions.
"""
import argparse
import asyncio
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

import asyncpg

from platforms.shared.runtime.database import resolve_database_url, resolve_environment_value

REFERENCE = Path(__file__).resolve().parents[1] / 'reference_data/sse-calendar-2025-2026.json'
CALENDAR_ID = 'CN.SSE_EQUITY_DAILY'


def reference_calendar():
    payload = json.loads(REFERENCE.read_text(encoding='utf-8'))
    if (payload['schema_version'] != 'exchange-holidays.v1' or payload['exchange'] != 'CN.SSE'
            or set(payload['years']) != {'2025', '2026'} or payload['timezone'] != 'Asia/Shanghai'):
        raise ValueError('Unexpected reviewed calendar scope')
    semantic = {key: value for key, value in payload.items() if key != 'reviewed_on'}
    digest = hashlib.sha256(json.dumps(semantic, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    zone = ZoneInfo(payload['timezone']); rows = []
    for year, ranges in sorted(payload['years'].items()):
        closed = set()
        for left, right in ranges:
            first, last = date.fromisoformat(left), date.fromisoformat(right)
            if first.year != int(year) or last.year != int(year) or not 0 <= (last-first).days < 16:
                raise ValueError('Invalid reviewed closure range')
            closed.update(first + timedelta(days=index) for index in range((last-first).days + 1))
        day = date(int(year), 1, 1)
        while day.year == int(year):
            trading = day.weekday() < 5 and day not in closed
            opened = datetime.combine(day, time(9, 30), zone) if trading else None
            ended = datetime.combine(day, time(15), zone) if trading else None
            breaks = [{'open_at': datetime.combine(day, time(11,30), zone).isoformat(),
                'close_at': datetime.combine(day, time(13), zone).isoformat()}] if trading else []
            rows.append((day, 1, opened, ended, trading, json.dumps(breaks, sort_keys=True)))
            day += timedelta(days=1)
    template = {'morning_open': '09:30', 'morning_close': '11:30', 'afternoon_open': '13:00',
        'afternoon_close': '15:00', 'trading_minutes': 240, 'reference_documents': payload['sources']}
    return {'calendar_id': CALENDAR_ID, 'version': 'sse-official-2025-2026-v1:' + digest,
        'timezone': payload['timezone'], 'source': 'SSE_OFFICIAL:' + digest,
        'session_template': template, 'effective_from': datetime(2025,1,1,tzinfo=zone),
        'effective_to': datetime(2027,1,1,tzinfo=zone), 'rows': rows, 'content_sha256': digest}


async def register(connection, instrument_ids=(), *, apply=False):
    ids = sorted(set(instrument_ids))
    if len(ids) > 100 or any(not re.fullmatch(r'EQUITY:CN\.SSE:(600|601|603|605)\d{3}', value) for value in ids):
        raise ValueError('Select at most 100 ordinary SSE main-board instruments explicitly')
    ref = reference_calendar(); spec = 'sse-ordinary-daily-v1:' + ref['content_sha256']
    async with connection.transaction(readonly=not apply):
        if apply:
            await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))", ref['calendar_id'] + ':' + ref['version'])
        existing = await connection.fetchrow('select * from market.market_calendars where calendar_id=$1 and version=$2', ref['calendar_id'], ref['version'])
        if existing:
            for key in ('timezone', 'source', 'effective_from', 'effective_to'):
                if existing[key] != ref[key]: raise ValueError('Registered calendar version differs from reviewed content')
            template = json.loads(existing['session_template']) if isinstance(existing['session_template'],str) else existing['session_template']
            if template != ref['session_template']: raise ValueError('Registered calendar template differs')
            actual = await connection.fetch("""select trading_date,session_no,open_at,close_at,is_trading_day,breaks from market.market_calendar_sessions
                where calendar_id=$1 and calendar_version=$2 order by trading_date,session_no""", ref['calendar_id'], ref['version'])
            normalized = [(row['trading_date'], row['session_no'], row['open_at'], row['close_at'], row['is_trading_day'],
                json.dumps(json.loads(row['breaks']) if isinstance(row['breaks'],str) else row['breaks'], sort_keys=True)) for row in actual]
            if normalized != ref['rows']: raise ValueError('Registered daily sessions differ; historical version is immutable')
        for value in ids:
            row = await connection.fetchrow('select asset_class,venue_id,display_name from market.instruments where instrument_id=$1', value)
            if not row or row['asset_class'] != 'EQUITY' or row['venue_id'] != 'CN.SSE' or row['display_name'].lstrip('*').upper().startswith('ST'):
                raise ValueError('Instrument is missing or not an ordinary SSE research instrument')
            current = await connection.fetchrow('select market_calendar_id,market_calendar_version,quantity_unit,quantity_increment,min_quantity,price_increment,contract_multiplier,effective_to from market.instrument_trading_specs where instrument_id=$1 and spec_version=$2', value, spec)
            if current:
                if current['effective_to'] is not None:
                    raise ValueError('Registered instrument spec has ended; use an explicit new revision')
                if tuple(current)[:-1] != (CALENDAR_ID, ref['version'], 'SHARE', 100, 100, Decimal('.01'), 1):
                    raise ValueError('Registered instrument spec version differs')
        if apply:
            if not existing:
                await connection.execute("""insert into market.market_calendars(calendar_id,version,timezone,source,session_template,effective_from,effective_to)
                    values($1,$2,$3,$4,$5::jsonb,$6,$7)""", CALENDAR_ID, ref['version'], ref['timezone'], ref['source'],
                    json.dumps(ref['session_template']), ref['effective_from'], ref['effective_to'])
                await connection.executemany("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,session_no,open_at,close_at,is_trading_day,breaks)
                    values($1,$2,$3,$4,$5,$6,$7,$8::jsonb)""", [(CALENDAR_ID, ref['version'], *row) for row in ref['rows']])
            for value in ids:
                await connection.execute("""insert into market.instrument_trading_specs(instrument_id,spec_version,effective_from,quantity_unit,quantity_increment,min_quantity,price_increment,
                    contract_multiplier,market_calendar_id,market_calendar_version) values($1,$2,clock_timestamp(),'SHARE',100,100,.01,1,$3,$4)
                    on conflict(instrument_id,spec_version) do nothing""", value, spec, CALENDAR_ID, ref['version'])
    return {'state': 'APPLIED' if apply else 'PLAN', 'calendar_id': CALENDAR_ID, 'version': ref['version'],
        'calendar_days': len(ref['rows']), 'trading_days': sum(row[4] for row in ref['rows']),
        'instrument_specs': len(ids), 'content_sha256': ref['content_sha256']}


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--instrument-id', action='append', default=[])
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    connection = await asyncpg.connect(resolve_environment_value('MIGRATION_DATABASE_URL') or resolve_database_url(), command_timeout=30)
    try:
        role = resolve_environment_value('MIGRATION_DATABASE_OWNER_ROLE')
        if role: await connection.execute('set role "' + role.replace('"','""') + '"')
        print(json.dumps(await register(connection, args.instrument_id, apply=args.apply)))
    finally: await connection.close()


if __name__ == '__main__': asyncio.run(main())
