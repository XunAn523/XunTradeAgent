"""Lossless prompt representation for the owned daily Paper replay only."""
from decimal import Decimal

from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import OpenAICompatibleTwoStageEngine

COMPACT_PROMPT_VERSION = 'pa-account-paper-daily-v2'


def expand_daily_rows(table):
    """Rebuild the original canonical dictionaries, including decimal precision."""
    for values in table['rows']:
        row = {**table['shared'], **dict(zip(table['columns'], values, strict=True))}
        if 'session_times' in table:
            day = row.pop('YYYYMMDD')
            date = day[:4] + '-' + day[4:6] + '-' + day[6:]
            for key, suffix in table['session_times'].items():
                row[key] = date + suffix
        close = Decimal(row['close'])
        for key, delta in table.get('offset_from_close', {}).items():
            row[key] = str(close + Decimal(delta))
        if table.get('turnover_equals_close_times_volume'):
            row['turnover'] = str(close * Decimal(row['volume']))
        for key, scale in table.get('decimal_places', {}).items():
            row[key] = format(Decimal(row[key]), f'.{scale}f')
        yield row


def compact_daily_rows(rows):
    """Keep every observation. Use a relation only when true for every row."""
    if not rows or any(set(row) != set(rows[0]) or row['timeframe'] != '1d'
                       or row['is_closed'] is not True for row in rows):
        raise ValueError('PA_DAILY_CLOSED_ROWS_REQUIRED')
    work = [row.copy() for row in rows]
    table = {'order': 'oldest first, K1 is the last row', 'count': len(rows)}
    times = {name: rows[0][name][10:] for name in ('open_time', 'close_time')}
    if all(all(row[name] == row['open_time'][:10] + suffix for name, suffix in times.items())
           for row in rows):
        table['session_times'] = times
        for row in work:
            row['YYYYMMDD'] = row.pop('open_time')[:10].replace('-', '')
            row.pop('close_time')

    # D0 may carry ten trailing decimal places even for exact cent prices.
    # Never round data to a coarser tick or reuse the first day's spread blindly.
    scales = {}
    for key in ('open', 'high', 'low', 'close', 'volume', 'turnover'):
        if any(row.get(key) is None for row in rows):
            continue
        digits = {-Decimal(row[key]).as_tuple().exponent for row in rows}
        if len(digits) == 1:
            scales[key] = digits.pop()
            for row in work:
                row[key] = format(Decimal(row[key]).normalize(), 'f')
    table['decimal_places'] = scales
    offsets = {}
    for key in ('open', 'high', 'low'):
        changes = {Decimal(row[key]) - Decimal(row['close']) for row in work}
        if len(changes) == 1 and key in scales:
            offsets[key] = format(changes.pop(), 'f')
            for row in work:
                del row[key]
    if offsets:
        table['offset_from_close'] = offsets
    if 'turnover' in scales and all(row['volume'] is not None and
            Decimal(row['turnover']) == Decimal(row['close']) * Decimal(row['volume']) for row in work):
        table['turnover_equals_close_times_volume'] = True
        for row in work:
            del row['turnover']

    shared = {k: v for k, v in work[0].items()
              if k not in ('close', 'YYYYMMDD') and all(row[k] == v for row in work)}
    columns = sorted(set(work[0]) - shared.keys())
    table.update(shared=shared, columns=columns, rows=[[row[k] for k in columns] for row in work])
    if list(expand_daily_rows(table)) != rows:
        raise ValueError('PA_COMPACT_ROUND_TRIP_FAILED')
    return table


class CompactPaperEngine(OpenAICompatibleTwoStageEngine):
    @staticmethod
    def _snapshot_context(snapshot):
        if (snapshot.fixture_version != 'OWNED_SYNTHETIC_D0_PA_V1' or snapshot.forming_bar is not None
                or len(snapshot.closed_bars) != 300 or snapshot.timeframe != '1d'
                or any(b.source.provider_id != 'parquet_replay' or b.instrument_id != snapshot.instrument_id
                       for b in snapshot.closed_bars)):
            raise ValueError('PA_OWNED_DAILY_SNAPSHOT_REQUIRED')
        table = compact_daily_rows([bar.to_dict() for bar in snapshot.closed_bars])
        return {**snapshot.to_dict(), 'closed_bars': table, 'forming_bar': None}
