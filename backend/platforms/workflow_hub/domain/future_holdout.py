"""Future means after declaration and bundle selection, never a relabelled prefix."""
from datetime import datetime

from platforms.data_hub.domain.range_delivery import RangeRequest,validate_sessions
from platforms.factor_hub.domain.mining_contracts import canonical_hash


def future_spec(design,known_rows,calendar,sessions,*,selected_at,bundle_hash):
    validate_sessions(sessions)
    policy=design['plan']['future_holdout']
    declared=datetime.fromisoformat(policy['declared_at']);known_close=datetime.fromisoformat(policy['known_last_close'])
    if (policy['version']!='future-first-reviewed-sessions-v1' or policy['session_count']!=59 or policy['purge_sessions']!=1
            or policy['reuse_exposed_holdout'] is not False or len(known_rows)!=policy['known_count']
            or known_rows[-1]['close_time']!=policy['known_last_close']):raise ValueError('FUTURE_DECLARATION_CHANGED')
    boundary=max(declared,known_close)
    future=sorted([row for row in sessions if row['is_trading_day'] and row['open_at']>boundary],key=lambda row:row['open_at'])[:59]
    if len(future)!=59:raise ValueError('FUTURE_REVIEWED_CALENDAR_REQUIRED')
    if selected_at>=future[0]['open_at']:raise ValueError('FUTURE_WINDOW_MISSED_BEFORE_SELECTION')
    if (len({row['open_at'] for row in future})!=59 or any(row['close_at']<=row['open_at'] for row in future)
            or (calendar.get('effective_to') and future[-1]['close_at']>=datetime.fromisoformat(calendar['effective_to']))):
        raise ValueError('FUTURE_CALENDAR_BOUNDS_INVALID')
    lower=datetime.fromisoformat(known_rows[0]['open_time'])
    known_sessions=sorted([row for row in sessions if row['is_trading_day'] and lower<=row['open_at']<=known_close],key=lambda row:row['open_at'])
    if [(datetime.fromisoformat(row['open_time']),datetime.fromisoformat(row['close_time'])) for row in known_rows]!=[
            (row['open_at'],row['close_at']) for row in known_sessions]:raise ValueError('FUTURE_CALENDAR_KNOWN_PREFIX_DIFFERS')
    request=RangeRequest(known_rows[0]['source']['provider_id'],known_rows[0]['instrument_id'],59,59,
        future[0]['open_at'],future[-1]['close_at'],use='BACKTEST')
    return {'version':'workflow-future-input-scope-v1','plan_hash':design['plan_hash'],'bundle_hash':bundle_hash,
        'known_snapshot_id':design['snapshot_id'],'known_snapshot_hash':design['snapshot_hash'],
        'known_prefix_hash':canonical_hash(known_rows),'known_count':len(known_rows),'calendar':calendar,
        'first_future_open':future[0]['open_at'].isoformat(),'last_future_close':future[-1]['close_at'].isoformat(),
        'session_hash':canonical_hash([{'open':row['open_at'].isoformat(),'close':row['close_at'].isoformat()} for row in future]),
        'selected_at':selected_at.isoformat(),'request':request.to_dict(),'unseen_policy':'DECLARED_THEN_SELECTED_BEFORE_FIRST_OPEN',
        'clock_evidence':policy.get('clock_evidence','WALL_CLOCK_ONLY'),
        'real_alpha_qualified':False,'live_qualified':False}
