from dataclasses import replace
from datetime import timedelta,timezone
from decimal import Decimal

import pytest

from platforms.data_hub.domain.range_delivery import RangeRequest,range_plan,verify_range,identity,content_identity
from platforms.data_hub.domain.quality import QualityStatus
from tests.market_consumer_support import bar


def fixture():
    seed=bar();bars=[]
    for index in range(6):
        opened=seed.open_time+timedelta(days=index)
        bars.append(replace(seed,open_time=opened,close_time=opened+(seed.close_time-seed.open_time)))
    sessions=[{'open_at':row.open_time,'close_at':row.close_time,'is_trading_day':True} for row in bars]
    return tuple(bars),sessions,bars[-1].close_time+timedelta(seconds=1)


def test_latest_intent_requires_minimum_window_and_accepts_contiguous_wider_history():
    bars,sessions,now=fixture();request=RangeRequest('parquet_replay',bars[0].instrument_id,3,6)
    plan=range_plan(request,sessions,now,{'id':'controlled','version':'1'})
    assert plan['required_count']==3 and not plan['waiting_for_window']
    assert verify_range(request,plan,bars,sessions,now=now)['content_hash']==content_identity(bars)
    assert verify_range(request,plan,bars[-3:],sessions,now=now)['bar_count']==3
    assert RangeRequest.from_dict(request.to_dict())==request


def test_explicit_future_range_is_frozen_but_cannot_claim_visibility():
    bars,sessions,now=fixture();as_of=bars[2].close_time
    request=RangeRequest('parquet_replay',bars[0].instrument_id,6,6,start_at=bars[0].open_time,end_at=bars[-1].open_time)
    plan=range_plan(request,sessions,as_of,{'id':'controlled','version':'1'})
    assert plan['waiting_for_window'] and plan['required_count']==6
    with pytest.raises(ValueError,match='CLOSED_YET'):verify_range(request,plan,bars,sessions,now=as_of)
    assert verify_range(request,plan,bars,sessions,now=now)['bar_count']==6


@pytest.mark.parametrize('fault',['gap','partial','future','quality','duplicate','changed_calendar','foreign'])
def test_partial_notifications_and_invalid_ranges_do_not_establish_readiness(fault):
    bars,sessions,now=fixture();request=RangeRequest('parquet_replay',bars[0].instrument_id,3,6)
    plan=range_plan(request,sessions,now,{'id':'controlled','version':'1'})
    if fault=='gap':bars=bars[:1]+bars[2:]
    elif fault=='partial':bars=bars[:-1]
    elif fault=='future':now=bars[-1].close_time-timedelta(seconds=1)
    elif fault=='quality':bars=(*bars[:-1],replace(bars[-1],quality_status=QualityStatus.PRELIMINARY))
    elif fault=='duplicate':bars=(*bars[1:],bars[-1])
    elif fault=='changed_calendar':sessions[-1]={**sessions[-1],'close_at':sessions[-1]['close_at']+timedelta(minutes=1)}
    else:bars=(*bars[:-1],replace(bars[-1],instrument_id='EQUITY:CN.SSE:600518'))
    with pytest.raises(ValueError):verify_range(request,plan,bars,sessions,now=now)


@pytest.mark.parametrize('values',[{'min_bars':True},{'max_bars':10001},{'use':'ORDER_INTENT'},
    {'provider_id':'tencent_us_public'},{'timeframe':'1m'},{'instrument_id':'EQUITY:CN.SSE:688001'}])
def test_first_range_contract_is_bounded_and_does_not_grant_execution(values):
    with pytest.raises(ValueError):RangeRequest(**{'provider_id':'parquet_replay','instrument_id':'EQUITY:CN.SSE:600519',**values})


def test_unreviewed_calendar_history_cannot_be_reported_as_full_requested_range():
    bars,sessions,now=fixture();calendar={'effective_from':bars[0].open_time.isoformat(),'effective_to':(now+timedelta(days=1)).isoformat()}
    request=RangeRequest('parquet_replay',bars[0].instrument_id,3,6,start_at=bars[0].open_time-timedelta(days=2),end_at=bars[-1].open_time)
    with pytest.raises(ValueError,match='NOT_REVIEWED'):range_plan(request,sessions,now,calendar)
    latest=RangeRequest('parquet_replay',bars[0].instrument_id,3,6)
    with pytest.raises(ValueError,match='NOT_REVIEWED'):range_plan(latest,sessions,now+timedelta(days=2),calendar)


def test_decimal_scale_and_timezone_roundtrip_preserves_semantic_content_only():
    bars,_,_=fixture();row=bars[0]
    stored=replace(row,open_time=row.open_time.astimezone(timezone(timedelta(hours=8))),
        close_time=row.close_time.astimezone(timezone(timedelta(hours=8))),open=row.open.quantize(Decimal('.00000000')),
        volume=row.volume.quantize(Decimal('.00000000')))
    assert content_identity([row])==content_identity([stored])
    assert identity([row.to_dict()])!=identity([stored.to_dict()])
    assert content_identity([row])!=content_identity([replace(stored,revision=2)])
