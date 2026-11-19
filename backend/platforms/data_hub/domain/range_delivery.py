"""Bounded closed daily-history intent and calendar-derived delivery scope."""
from dataclasses import dataclass
from datetime import datetime,timezone
from decimal import Decimal,localcontext
import hashlib
import json
import re


def identity(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()


def content_identity(rows):
    canonical=[]
    with localcontext() as arithmetic:
        arithmetic.prec=128
        for row in rows:
            body=dict(row.to_dict() if hasattr(row,'to_dict') else row)
            for name in ('open_time','close_time'):
                parsed=datetime.fromisoformat(body[name])
                if parsed.tzinfo is None:raise ValueError('RANGE_CANONICAL_AWARE_TIME_REQUIRED')
                body[name]=parsed.astimezone(timezone.utc).isoformat()
            for name in ('open','high','low','close','volume','turnover'):
                if body[name] is not None:
                    value=Decimal(str(body[name]))
                    if not value.is_finite():raise ValueError('RANGE_CANONICAL_FINITE_VALUE_REQUIRED')
                    body[name]=format(value.normalize(),'f') if value else '0'
            canonical.append(body)
    return identity(canonical)


@dataclass(frozen=True)
class RangeRequest:
    provider_id:str
    instrument_id:str
    min_bars:int=300
    max_bars:int=1000
    start_at:datetime|None=None
    end_at:datetime|None=None
    timeframe:str='1d'
    use:str='FACTOR'

    def __post_init__(self):
        if (self.provider_id not in {'parquet_replay','eastmoney_public','sina_public'} or self.timeframe!='1d'
                or not re.fullmatch(r'EQUITY:CN\.SSE:(600|601|603|605)\d{3}',self.instrument_id) or self.use not in {'FACTOR','BACKTEST'}):
            raise ValueError('RANGE_DELIVERY_SCOPE_UNSUPPORTED')
        if type(self.min_bars) is not int or type(self.max_bars) is not int or not 1<=self.min_bars<=self.max_bars<=10000:
            raise ValueError('RANGE_DELIVERY_SIZE_INVALID')
        if any(value is not None and (not isinstance(value,datetime) or value.tzinfo is None) for value in (self.start_at,self.end_at)):
            raise ValueError('RANGE_DELIVERY_AWARE_TIME_REQUIRED')
        if self.start_at and self.end_at and self.start_at>=self.end_at:raise ValueError('RANGE_DELIVERY_BOUNDS_INVALID')

    def to_dict(self):
        return {'version':'market-range-request-v1','provider_id':self.provider_id,'instrument_id':self.instrument_id,
            'timeframe':self.timeframe,'use':self.use,'min_bars':self.min_bars,'max_bars':self.max_bars,
            'start_at':self.start_at.astimezone(timezone.utc).isoformat() if self.start_at else None,
            'end_at':self.end_at.astimezone(timezone.utc).isoformat() if self.end_at else None}

    @classmethod
    def from_dict(cls,value):
        if value.get('version')!='market-range-request-v1':raise ValueError('RANGE_REQUEST_VERSION_UNSUPPORTED')
        raw={key:datetime.fromisoformat(item) if key in {'start_at','end_at'} and item else item for key,item in value.items() if key!='version'}
        return cls(**raw)


def validate_sessions(sessions):
    for row in sessions:
        if row['is_trading_day'] and (any(not isinstance(row[name],datetime) or row[name].tzinfo is None for name in ('open_at','close_at'))
                or row['close_at']<=row['open_at']):raise ValueError('RANGE_CALENDAR_SESSIONS_INVALID')


def range_plan(request,sessions,as_of,calendar):
    if as_of.tzinfo is None:raise ValueError('RANGE_PLAN_AUTHORITY_TIME_REQUIRED')
    validate_sessions(sessions)
    effective_from=datetime.fromisoformat(calendar['effective_from']) if calendar.get('effective_from') else None
    effective_to=datetime.fromisoformat(calendar['effective_to']) if calendar.get('effective_to') else None
    if ((effective_from and (as_of<effective_from or (request.start_at and request.start_at<effective_from)))
            or (effective_to and (as_of>=effective_to or (request.end_at and request.end_at>=effective_to)))):
        raise ValueError('RANGE_CALENDAR_BOUNDS_NOT_REVIEWED')
    eligible=[row for row in sessions if row['is_trading_day'] and (request.start_at is None or row['open_at']>=request.start_at)
        and (row['open_at']<=request.end_at if request.end_at else row['close_at']<=as_of)]
    eligible=sorted(eligible,key=lambda row:row['open_at'])
    if request.start_at is None:eligible=eligible[-request.max_bars:]
    if len(eligible)<request.min_bars:raise ValueError('RANGE_CALENDAR_OR_HISTORY_INSUFFICIENT')
    if len(eligible)>request.max_bars:raise ValueError('RANGE_EXPLICIT_BOUNDS_EXCEED_BUDGET')
    required=eligible if request.start_at is not None else eligible[-request.min_bars:]
    pairs=lambda rows:[{'open':row['open_at'].isoformat(),'close':row['close_at'].isoformat()} for row in rows]
    if (len({row['open_at'] for row in eligible})!=len(eligible) or any(row['close_at']<=row['open_at'] for row in eligible)):
        raise ValueError('RANGE_CALENDAR_SESSIONS_INVALID')
    return {'version':'market-range-plan-v1','calendar':calendar,'as_of':as_of.isoformat(),
        'first_allowed_open':eligible[0]['open_at'].isoformat(),'last_required_open':required[-1]['open_at'].isoformat(),
        'last_required_close':required[-1]['close_at'].isoformat(),'first_required_open':required[0]['open_at'].isoformat(),
        'required_count':len(required),'required_calendar_hash':identity(pairs(required)),
        'minimum_bars':request.min_bars,'maximum_bars':request.max_bars,
        'waiting_for_window':required[-1]['close_at']>as_of}


def verify_range(request,plan,bars,sessions,*,now):
    if now.tzinfo is None:raise ValueError('RANGE_VERIFICATION_AUTHORITY_TIME_REQUIRED')
    validate_sessions(sessions)
    if not bars:raise ValueError('RANGE_CLICKHOUSE_NOT_VISIBLE')
    rows=tuple(sorted(bars,key=lambda row:row.open_time))
    if len(rows)<request.min_bars or len(rows)>request.max_bars:raise ValueError('RANGE_RETURNED_COUNT_INSUFFICIENT')
    first=datetime.fromisoformat(plan['first_required_open']);last=datetime.fromisoformat(plan['last_required_open'])
    expected=[row for row in sessions if row['is_trading_day'] and first<=row['open_at']<=last]
    digest=identity([{'open':row['open_at'].isoformat(),'close':row['close_at'].isoformat()} for row in expected])
    if digest!=plan['required_calendar_hash'] or len(expected)!=plan['required_count']:raise ValueError('RANGE_FROZEN_CALENDAR_CHANGED')
    required=[row for row in rows if first<=row.open_time<=last]
    if [(row.open_time,row.close_time) for row in required]!=[(row['open_at'],row['close_at']) for row in expected]:
        raise ValueError('RANGE_REQUIRED_SESSIONS_MISSING')
    all_expected=[row for row in sessions if row['is_trading_day'] and rows[0].open_time<=row['open_at']<=rows[-1].open_time]
    if [(row.open_time,row.close_time) for row in rows]!=[(row['open_at'],row['close_at']) for row in all_expected]:
        raise ValueError('RANGE_RETURNED_HISTORY_HAS_GAP')
    if (rows[0].open_time<datetime.fromisoformat(plan['first_allowed_open']) or rows[-1].open_time>last
            or any(row.source.provider_id!=request.provider_id or row.instrument_id!=request.instrument_id or row.timeframe.value!='1d'
                or not row.is_closed or row.quality_status.value!='AVAILABLE' for row in rows)):
        raise ValueError('RANGE_RETURNED_SCOPE_OR_QUALITY_INVALID')
    if any(row.close_time>now for row in rows):raise ValueError('RANGE_RETURNED_FACT_NOT_CLOSED_YET')
    return {'version':'market-range-readable-v1','bar_count':len(rows),'first_open':rows[0].open_time.isoformat(),
        'last_open':rows[-1].open_time.isoformat(),'last_close':rows[-1].close_time.isoformat(),
        'content_hash':content_identity(rows),'hash_policy':'CANONICAL_VALUES_UTC_DECIMAL_V1',
        'plan_hash':identity(plan),'read_authority':'VERIFIED_CLICKHOUSE_RANGE'}
