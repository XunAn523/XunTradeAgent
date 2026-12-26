"""Independent date checks for the two fixed, synthetic daily observation slots."""
from datetime import date, datetime, timedelta
from functools import lru_cache
from zoneinfo import ZoneInfo


@lru_cache(maxsize=2)
def _days(version):
    from scripts.register_sse_calendar import LEGACY_VERSION, reference_calendar

    # The original loop-1 receipts predate explicit calendar version stamping.
    ref = reference_calendar(through=2026) if version in (None, LEGACY_VERSION) else reference_calendar()
    if version is not None and ref['version'] != version:
        raise ValueError('Unreviewed observation calendar')
    return {row[0]: (row[2], row[3]) for row in ref['rows'] if row[4]}


def _at(value):
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError('Naive observation')
    return result


def _day(value):
    return _at(value).astimezone(ZoneInfo('Asia/Shanghai')).date()


def verify_dates(report, source, gates, result, now):
    version = source.get('calendar_version')
    if report.get('calendar_version', version) != version:
        raise ValueError('Calendar drift')
    days = _days(version)
    observed = result['observed']
    stop = _at(report['stop_before'])
    horizon = min(now, _at(report['checked_at']))
    if result['flow'] == 'A':
        candidates = gates['a_actual_dates']['evidence']['candidate_sessions']
        if len(candidates) != 3:
            raise ValueError('Incomplete candidate schedule')
        scheduled = [date.fromisoformat(row['trading_date']) for row in candidates]
        if scheduled != [d for d in days if d >= scheduled[0]][:3]:
            raise ValueError('Unexpected A schedule')
        for day, row in zip(scheduled, candidates):
            if (_at(row['open_at']), _at(row['close_at'])) != days[day]:
                raise ValueError('Candidate clock differs')
        if report['state'] == 'COMPLETED':
            # Early RUN_ENDED omits sessions, but carries independently checked gates.
            closed = scheduled[:observed]
        else:
            sessions = report['sessions']
            if any(s['eligible'] is not True for s in sessions):
                raise ValueError('Ineligible A date')
            closed = [date.fromisoformat(s['date']) for s in sessions]
    else:
        anchor = source['plan']['valid_until']
        first = _day(anchor)
        if days[first][1] != _at(anchor):
            raise ValueError('Unrecognized entry close')
        scheduled = [d for d in days if d >= first and days[d][1] < stop]
        closed = [date.fromisoformat(d) for d in report['closed_dates']]
    if len(closed) != observed or closed != scheduled[:observed]:
        raise ValueError('Out-of-order observation')
    if any(days[d][1] > horizon or days[d][1] >= stop for d in closed):
        raise ValueError('Close not reached in approved window')
    result['timeline'] = [dict(date=d.isoformat(), state='CLOSED') for d in closed]
    if report.get('next_close'):
        if (report['state'] != 'WAIT' or observed >= len(scheduled)
                or _at(report['next_close']) != days[scheduled[observed]][1]):
            raise ValueError('Unexpected next close')
        pending = scheduled[observed]
        result['timeline'].append(dict(date=pending.isoformat(),state='PENDING'))
        deadline = next((opened for day, (opened, _) in days.items() if day > pending), stop)
        if now >= min(stop, deadline):
            result['alert'] = 'MISSED_WINDOW'


def progress(result, now):
    if result['state'] == 'PASS':
        return 'FINISHED'
    if result['state'] == 'UNAVAILABLE':
        return 'UNKNOWN'
    if (result['reason'] in {'MISSED_PREOPEN_TARGET_WINDOW', 'PA_MISSED_CLOSE_NO_BACKFILL',
                             'END_OF_CAPTURE_WINDOW', 'REVIEWED_WINDOW_ENDED'}
            or (result['state'] == 'WAIT' and now >= _at(result['stop_before']))):
        result['alert'] = 'MISSED_WINDOW'
    if result['alert'] == 'MISSED_WINDOW':
        return 'OVERDUE'
    if result['observer'] == 'OFFLINE':
        result['alert'] = 'OBSERVER_OFFLINE'
        return 'REVIEW'
    if result['observer'] == 'OVERDUE':
        result['alert'] = 'CHECK_OVERDUE'
        return 'OVERDUE'
    if result['state'] == 'WAIT' and result['observer'] == 'UNKNOWN':
        return 'UNKNOWN'
    if result['state'] == 'WAIT' and result['next_close']:
        return 'WAITING_CLOSE' if now < _at(result['next_close']) else 'ADVANCING'
    if (result['state'] == 'WAIT' and result['reason'] == 'INSPECT_POST_CLOSE_GATES'
            and result['observer'] == 'RUNNING' and now < _at(result['checked_at'])+timedelta(minutes=16)):
        return 'ADVANCING'
    result['alert'] = result['alert'] or 'REVIEW_REQUIRED'
    return 'REVIEW'
