from copy import deepcopy
from datetime import timedelta,datetime

import pytest

from platforms.data_hub.application.owned_synthetic_history import registered_history
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.future_holdout import future_spec
from platforms.workflow_hub.domain.study import future_study_plan
from scripts.register_sse_calendar import reference_calendar
from scripts.synthetic_paper_feed import closed_bars


def fixture():
    reference=reference_calendar();now=datetime.fromisoformat('2026-11-19T15:00:00+08:00')
    rows=[row.to_dict() for row in closed_bars(now)[:300]]
    declared=datetime.fromisoformat(rows[-1]['close_time'])+timedelta(seconds=1)
    plan=future_study_plan(300,declared_at=declared.isoformat(),known_last_close=rows[-1]['close_time'])
    plan['future_holdout']['clock_evidence']='CONTROLLED_UNIT_CLOCK'
    design={'plan':plan,'plan_hash':canonical_hash(plan),'snapshot_id':'known','snapshot_hash':'a'*64}
    sessions=[{'open_at':row[2],'close_at':row[3],'is_trading_day':row[4]} for row in reference['rows']]
    calendar={'market_calendar_id':reference['calendar_id'],'version':reference['version'],'timezone':reference['timezone'],
        'effective_from':reference['effective_from'].isoformat(),'effective_to':reference['effective_to'].isoformat()}
    return design,rows,calendar,sessions,declared+timedelta(seconds=1)


def test_future_scope_cannot_reuse_known_rows_or_select_after_first_open():
    design,rows,calendar,sessions,selected=fixture()
    spec=future_spec(design,rows,calendar,sessions,selected_at=selected,bundle_hash='b'*64)
    assert datetime.fromisoformat(spec['first_future_open'])>selected
    assert spec['request']['use']=='BACKTEST' and spec['request']['min_bars']==spec['request']['max_bars']==59
    assert spec['known_prefix_hash']==canonical_hash(rows) and spec['clock_evidence']=='CONTROLLED_UNIT_CLOCK'
    with pytest.raises(ValueError,match='MISSED'):
        future_spec(design,rows,calendar,sessions,selected_at=datetime.fromisoformat(spec['first_future_open']),bundle_hash='b'*64)
    design['plan']['future_holdout']['reuse_exposed_holdout']=True
    with pytest.raises(ValueError,match='DECLARATION'):future_spec(design,rows,calendar,sessions,selected_at=selected,bundle_hash='b'*64)


def test_missing_reviewed_future_calendar_and_changed_known_prefix_stay_unavailable():
    design,rows,calendar,sessions,selected=fixture()
    with pytest.raises(ValueError,match='CALENDAR_REQUIRED'):
        future_spec(design,rows,calendar,[row for row in sessions if row['open_at'] is None or row['open_at']<=selected],selected_at=selected,bundle_hash='b'*64)
    changed=deepcopy(sessions)
    first=next(row for row in changed if row['is_trading_day'])
    first['open_at']+=timedelta(seconds=1)
    with pytest.raises(ValueError,match='PREFIX_DIFFERS'):future_spec(design,rows,calendar,changed,selected_at=selected,bundle_hash='b'*64)


@pytest.mark.parametrize('field',['open_at','close_at'])
def test_invalid_registered_trading_session_is_a_visible_metadata_failure(field):
    design,rows,calendar,sessions,selected=fixture()
    next(row for row in sessions if row['is_trading_day'])[field]=None
    with pytest.raises(ValueError,match='CALENDAR_SESSIONS_INVALID'):
        future_spec(design,rows,calendar,sessions,selected_at=selected,bundle_hash='b'*64)


def test_registered_generator_preserves_original_prefix_and_requires_append_only_calendar():
    _,_,calendar,sessions,_=fixture()
    at=datetime.fromisoformat('2026-11-19T15:00:00+08:00')
    assert registered_history(at,sessions,calendar,instrument_id='EQUITY:CN.SSE:600519')==closed_bars(at)
    # A deliberately controlled append tests the algorithm, not official 2027 dates.
    reference=reference_calendar();day=reference['effective_to']
    extension=[]
    for offset in range(20):
        date=day+timedelta(days=offset)
        if date.weekday()<5:extension.append({'open_at':date.replace(hour=9,minute=30),'close_at':date.replace(hour=15),'is_trading_day':True})
    later=extension[-1]['close_at'];calendar={**calendar,'version':'CONTROLLED_APPEND_NOT_OFFICIAL_2027','effective_to':(later+timedelta(days=1)).isoformat()}
    result=registered_history(later,sessions+extension,calendar,instrument_id='EQUITY:CN.SSE:600519')
    old=closed_bars(reference['effective_to']-timedelta(seconds=1))
    assert result[:len(old)]==old and len(result)==len(old)+len(extension)
    with pytest.raises(ValueError,match='PREFIX_CHANGED'):
        registered_history(later,[row for row in sessions if row['open_at']!=old[0].open_time]+extension,calendar,instrument_id='EQUITY:CN.SSE:600519')
