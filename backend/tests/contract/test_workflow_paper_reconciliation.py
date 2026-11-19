from copy import deepcopy
from datetime import datetime,timedelta,timezone
from decimal import Decimal as D

import pytest

from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.workflow_hub.domain.paper_reconciliation import financial_replay,runtime_dates


def financial():
    at=datetime(2026,11,2,1,30,tzinfo=timezone.utc)
    fills=[{'fill_id':'buy','order_id':'entry','side':'BUY','fill_quantity':D(1000),'price':D(10),'fee':D(5),
        'execution_bar_open':at,'trading_session':at.date()},
        {'fill_id':'sell','order_id':'exit','side':'SELL','fill_quantity':D(500),'price':D(11),'fee':D('7.75'),
        'execution_bar_open':at+timedelta(days=1),'trading_session':(at+timedelta(days=1)).date()}]
    entries=[{'entry_type':'OPENING_BALANCE','amount':D(1000000),'reference_type':'ACCOUNT_OPENING','reference_id':'account'}]
    for fill,notional in zip(fills,(-10000,5500)):
        entries.extend([{'entry_type':kind,'amount':D(amount),'reference_type':'FILL','reference_id':fill['fill_id']}
            for kind,amount in [('FILL',notional),('FEE',-fill['fee'])]])
    sessions=[{'open_time':at,'open_price':'10','close_price':'10','trading_session':at.date(),
        'account':{'cash':'989995','quantity':'1000','available':'0','total_fees':'5','lot_count':1,'equity':'999995'}},
        {'open_time':at+timedelta(days=1),'open_price':'11','close_price':'11','trading_session':(at+timedelta(days=1)).date(),
        'account':{'cash':'995487.25','quantity':'500','available':'500','total_fees':'12.75','lot_count':1,'equity':'1000987.25'}}]
    return fills,entries,sessions,{'cash':D('995487.25'),'quantity':500,'lot_quantity':500,'reserved_cash':0,'average_price':10,'realized_pnl':500}


def test_financial_replay_matches_fixed_cash_fees_cost_and_settlement():
    fills,entries,sessions,end=financial()
    report=financial_replay(ExecutionConfig(),fills,entries,sessions,**end)
    assert D(report['total_fees'])==D('12.75') and D(report['realized_pnl'])==500
    assert report['points'][0]['opening_equity']=='1000000'
    assert D(report['points'][1]['opening_equity'])==1000995 and D(report['points'][1]['fees_before'])==5


@pytest.mark.parametrize('fault',['fee','cash_posting','unknown_posting','balance','quantity','lots','reserved','cost','realized','receipt','duplicate'])
def test_financial_inconsistency_is_never_an_observation(fault):
    fills,entries,sessions,end=financial()
    if fault=='fee':fills[0]['fee']+=1
    elif fault=='cash_posting':entries[-1]['amount']+=1
    elif fault=='unknown_posting':entries.append({'entry_type':'DEPOSIT','reference_type':'MANUAL','reference_id':'x','amount':1})
    elif fault=='receipt':sessions[-1]['account']['available']='1000'
    elif fault=='duplicate':fills.append(deepcopy(fills[-1]))
    else:end[{'balance':'cash','quantity':'quantity','lots':'lot_quantity','reserved':'reserved_cash','cost':'average_price','realized':'realized_pnl'}[fault]]+=1
    with pytest.raises(ValueError):financial_replay(ExecutionConfig(),fills,entries,sessions,**end)


def dates():
    at=datetime(2026,11,2,1,30,tzinfo=timezone.utc)
    binding={'binding_id':'binding','run_id':'run','bundle_hash':'a'*64,'created_at':at-timedelta(hours=1),'body':{'policy':{'minimum_runtime_sessions':3}}}
    expected=[];sessions=[]
    for offset in range(3):
        opened=at+timedelta(days=offset);closed=opened+timedelta(hours=5,minutes=30)
        expected.append({'trading_date':opened.date(),'open_at':opened,'close_at':closed})
        receipt={'binding_id':'binding','run_id':'run','bundle_hash':'a'*64,'clock_evidence':'WALL_CLOCK_ONLY','eligible_runtime_session':True,
            'open_time':opened.isoformat(),'observed_at':closed.isoformat(),'execution':{'state':'NO_ACTION'},'source_event_id':'event',
            'correlation_id':'correlation','decision_source':'QUANT_STRATEGY','live_qualified':False,'real_alpha_qualified':False}
        sessions.append({'open_time':opened,'close_time':closed,'created_at':closed+timedelta(seconds=1),'receipt':receipt})
    return binding,expected,sessions,sessions[-1]['created_at']+timedelta(seconds=1)


def test_three_registered_real_clock_sessions_are_required():
    assert runtime_dates(*dates()) is None


@pytest.mark.parametrize('fault',['historical','missing_date','missing_session','same_date','future','seed','future_effective','recorded_before_close','gap','blocked','ineligible','foreign','alpha','missing_event'])
def test_seed_fixture_gap_and_invalid_clock_never_pass_elapsed_gate(fault):
    binding,expected,sessions,now=dates()
    if fault=='historical':binding['body']['clock_evidence']='CONTROLLED_HISTORICAL_FIXTURE'
    elif fault=='missing_date':expected.pop()
    elif fault=='missing_session':sessions.pop()
    elif fault=='same_date':expected[1]['trading_date']=expected[0]['trading_date']
    elif fault=='future':now=sessions[-1]['close_time']-timedelta(seconds=1)
    elif fault=='seed':binding['created_at']=sessions[0]['close_time']
    elif fault=='future_effective':binding['effective_from']=sessions[0]['close_time']
    elif fault=='recorded_before_close':sessions[0]['created_at']=sessions[0]['close_time']-timedelta(seconds=1)
    elif fault=='gap':expected[1]['open_at']+=timedelta(days=1)
    elif fault=='blocked':sessions[0]['receipt']['execution']['state']='BLOCKED'
    elif fault=='ineligible':sessions[0]['receipt']['eligible_runtime_session']=False
    elif fault=='foreign':sessions[0]['receipt']['bundle_hash']='b'*64
    elif fault=='alpha':sessions[0]['receipt']['real_alpha_qualified']=True
    else:sessions[0]['receipt']['source_event_id']=None
    assert runtime_dates(binding,expected,sessions,now)
