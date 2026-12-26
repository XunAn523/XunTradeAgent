from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from platforms.workflow_hub.application.pa_close_boundary import (
    close_status, deadline, fill_cutoff, TIMEOUT,
)
from platforms.workflow_hub.application.pa_order_context import fill_denial


END = datetime.fromisoformat('2026-12-28T15:00:00+08:00')
BAR = SimpleNamespace(open_time=END.replace(hour=9,minute=30),close_time=END)


def test_delivery_grace_does_not_extend_price_window():
    assert deadline(END)==END+timedelta(seconds=120)
    assert fill_cutoff(BAR,END,END) is None
    assert fill_cutoff(BAR,END,deadline(END)-timedelta(microseconds=1)) is None
    assert fill_cutoff(BAR,END,deadline(END))==TIMEOUT
    assert fill_cutoff(BAR,END,deadline(END)+timedelta(days=1))==TIMEOUT
    expired = 'PA_PLAN_EXPIRED_BEFORE_FILL'
    assert fill_cutoff(BAR,END-timedelta(minutes=1),END)==expired
    assert fill_cutoff(BAR,BAR.open_time,END)==expired
    assert fill_cutoff(BAR,END+timedelta(days=1),END) is None
    assert fill_cutoff(BAR,END+timedelta(days=1),END+timedelta(days=1))=='PA_PRIOR_BAR_AFTER_EXPIRY'
    with pytest.raises(ValueError,match='NOT_REACHED'):
        fill_cutoff(BAR,END,END-timedelta(seconds=1))


@pytest.mark.parametrize('processed,seconds,expected',[
    (None,0,'NOT_APPLICABLE'),(False,1,'WAITING_CLOSE'),(False,120,TIMEOUT),
    (True,10,'PROCESSED'),(True,300,'PROCESSED'),
])
async def test_frozen_scope_and_closed_cursor(processed,seconds,expected):
    db=AsyncMock()
    db.fetchrow.return_value=None if processed is None else dict(processed=processed)
    ctx=dict(calendar_id='calendar',calendar_version='v1',provider_id='parquet_replay',
             instrument_id='EQUITY:CN.SSE:600036',timeframe='1d')
    order=dict(instrument_id=ctx['instrument_id'],execution_context=ctx,submitted_at=BAR.open_time)
    assert await close_status(db,order,END,END+timedelta(seconds=seconds))==expected
    assert db.fetchrow.await_args.args[1:]==('calendar','v1','parquet_replay',
        ctx['instrument_id'],'1d',END,BAR.open_time)
    order['instrument_id']='EQUITY:CN.SSE:600519'
    with pytest.raises(ValueError,match='SCOPE_CHANGED'):
        await close_status(db,order,END,END)


async def test_protection_never_depends_on_expired_entry():
    db=AsyncMock()
    order=dict(execution_context={'pa_plan':{'plan_id':'old'}},source_type='PROTECTION')
    assert await fill_denial(db,order,BAR) is None
    db.fetchval.assert_not_awaited()
    db.fetchrow.assert_not_awaited()


@pytest.mark.parametrize('processed,reason',[(False,TIMEOUT),(True,'PA_PLAN_EXPIRED_BEFORE_FILL')])
async def test_next_day_cannot_replace_missing_close(monkeypatch, processed, reason):
    from platforms.workflow_hub.application import pa_order_context
    approved = dict(plan_hash='frozen',approval_id='approved')
    monkeypatch.setattr(pa_order_context,'authority',AsyncMock(return_value=(approved,SimpleNamespace(valid_until=END))))
    next_day = SimpleNamespace(open_time=BAR.open_time+timedelta(days=1),close_time=END+timedelta(days=1))
    ctx = dict(calendar_id='x',calendar_version='v',provider_id='parquet_replay',
               timeframe='1d',instrument_id='symbol',pa_plan=dict(approved,plan_id='plan'))
    row = dict(execution_context=ctx,source_type='AGENT',source_id='plan',
               instrument_id='symbol',submitted_at=BAR.open_time)
    db=AsyncMock()
    db.fetchval.return_value=next_day.close_time
    db.fetchrow.return_value=dict(processed=processed)
    assert await fill_denial(db,row,next_day)==reason
