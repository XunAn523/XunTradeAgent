"""Plan or append the reviewed SSE daily research calendar.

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


LEGACY_VERSION = 'sse-official-2025-2026-v1:c3bd4607f0f1764a1d44ff45e913e8501509285345ba095556879e810f00d75e'
LATEST_YEAR = 2027


def reference_calendar(*, through=LATEST_YEAR):
    if through not in range(2026, LATEST_YEAR + 1):
        raise ValueError('Unreviewed calendar year')
    payload = json.loads(REFERENCE.read_text(encoding='utf-8'))
    if (payload['schema_version'] != 'exchange-holidays.v1' or payload['exchange'] != 'CN.SSE'
            or set(payload['years']) != {'2025', '2026'} or payload['timezone'] != 'Asia/Shanghai'):
        raise ValueError('Unexpected reviewed calendar scope')
    for year in range(2027, through + 1):
        extension = json.loads(REFERENCE.with_name(f'sse-calendar-{year}.json').read_text(encoding='utf-8'))
        if (any(extension.get(k) != payload[k] for k in ('schema_version', 'exchange', 'timezone'))
                or set(extension['years']) != {str(year)} or not extension['years'][str(year)]
                or [s['year'] for s in extension['sources']] != [year]
                or not extension['sources'][0]['url'].startswith('https://www.sse.com.cn/')):
            raise ValueError('Unexpected annual calendar scope')
        payload['years'].update(extension['years'])
        payload['sources'].extend(extension['sources'])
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
    version = f'sse-official-2025-{through}-v1:' + digest
    if through == 2026 and version != LEGACY_VERSION:
        raise ValueError('Historical calendar changed')
    if through > 2026:
        old = reference_calendar(through=through - 1)['rows']
        if rows[:len(old)] != old:
            raise ValueError('Cannot rewrite prior exchange sessions')
    return {'calendar_id': CALENDAR_ID, 'version': version,
        'timezone': payload['timezone'], 'source': 'SSE_OFFICIAL:' + digest,
        'session_template': template, 'effective_from': datetime(2025,1,1,tzinfo=zone),
        'effective_to': datetime(through+1,1,1,tzinfo=zone), 'rows': rows, 'content_sha256': digest}


def horizon(ref, now):
    """Exclude sessions already opened, as required by future_spec."""
    if now.utcoffset() is None:
        raise ValueError('Aware authority time required')
    future = [row for row in ref['rows'] if row[4] and row[2] > now]
    remaining = len(future)
    state = ('EXPIRED' if now >= ref['effective_to'] else
             'INSUFFICIENT' if remaining < 59 else 'RENEW_SOON' if remaining < 90 else 'OK')
    return dict(version=ref['version'], checked_at=now.isoformat(), state=state,
                expires=ref['effective_to'].isoformat(), remaining=remaining, required=59,
                next_open=future[0][2].isoformat() if future else None,
                holdout_end=future[58][3].isoformat() if remaining >= 59 else None)


async def register(connection, instrument_ids=(), *, apply=False, through=LATEST_YEAR):
    ids = sorted(set(instrument_ids))
    if len(ids) > 100 or any(not re.fullmatch(r'EQUITY:CN\.SSE:(600|601|603|605)\d{3}', value) for value in ids):
        raise ValueError('Select at most 100 ordinary SSE main-board instruments explicitly')
    ref = reference_calendar(through=through); spec = 'sse-ordinary-daily-v1:' + ref['content_sha256']
    async with connection.transaction(readonly=not apply):
        now = await connection.fetchval('select clock_timestamp()')
        if apply and now >= ref['effective_to']:
            raise ValueError('Cannot publish expired calendar')
        if apply:
            await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))", ref['calendar_id'])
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
            elif apply and through < LATEST_YEAR and await connection.fetchval("""
                    select exists(select from market.instrument_trading_specs s join market.market_calendars c
                    on c.calendar_id=s.market_calendar_id and c.version=s.market_calendar_version
                    where s.instrument_id=$1 and c.calendar_id=$2 and c.effective_to>$3)""",
                    value, CALENDAR_ID, ref['effective_to']):
                raise ValueError('Refusing to supersede a longer reviewed calendar')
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
        'instrument_specs': len(ids), 'content_sha256': ref['content_sha256'], 'coverage': horizon(ref, now)}


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--instrument-id', action='append', default=[])
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--coverage-only', action='store_true', help='Read shipped references only. No database access.')
    args = parser.parse_args()
    if args.coverage_only:
        if args.apply or args.instrument_id:
            parser.error('Coverage is read-only')
        now = datetime.now(ZoneInfo('Asia/Shanghai'))
        print(json.dumps([horizon(reference_calendar(through=y), now) for y in range(2026, LATEST_YEAR+1)]))
        return
    connection = await asyncpg.connect(resolve_environment_value('MIGRATION_DATABASE_URL') or resolve_database_url(), command_timeout=30)
    try:
        role = resolve_environment_value('MIGRATION_DATABASE_OWNER_ROLE')
        if role: await connection.execute('set role "' + role.replace('"','""') + '"')
        print(json.dumps(await register(connection, args.instrument_id, apply=args.apply)))
    finally: await connection.close()


if __name__ == '__main__': asyncio.run(main())
