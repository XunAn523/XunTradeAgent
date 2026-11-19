from copy import deepcopy
from datetime import timedelta

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.adapters.bundle_process import compute_backtests
from platforms.workflow_hub.domain.bundles import assemble
from platforms.workflow_hub.domain.combinations import build_combinations
from platforms.workflow_hub.domain.runtime_feedback import contrast_role,runtime_contrast,decision,window_reason,MINIMUM_SESSIONS
from tests.contract.test_workflow_combinations import body
from tests.contract.test_workflow_paper_reconciliation import dates


def inputs():
    roles,rows,plan=body();roles['proposal_origin']='DETERMINISTIC_FIXTURE'
    design={'scope':'SYNTHETIC_TECHNICAL','plan_hash':canonical_hash(plan),'snapshot_hash':roles['snapshot_hash'],'plan':plan}
    combos={'role_result_hash':canonical_hash(roles),'plan_hash':design['plan_hash'],'snapshot_hash':design['snapshot_hash'],
        'combinations':build_combinations(roles,plan)}
    return assemble(combos,roles,design)[0],roles,rows,plan


@pytest.mark.asyncio
async def test_runtime_pair_keeps_frozen_mappings_and_matches_isolated_process(tmp_path):
    bundle,roles,rows,plan=inputs();before=deepcopy(bundle)
    selection=contrast_role(bundle,roles);segment={'start':180,'stop':182}
    expected=runtime_contrast(bundle,plan,rows,segment,selection)
    actual=await compute_backtests('controlled-runtime-pair',{'operation':'RUNTIME','bundle':bundle,'plan':plan,
        'rows':rows,'segment':segment,'selection':selection},tmp_path/'runtime-compute')
    assert actual==expected and bundle==before
    assert [item['label'] for item in actual['trials']]==['baseline','without_role']
    assert actual['scope']=='RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT'
    assert all(item['header']['metrics']['sample_count']==3 for item in actual['trials'])
    assert decision(actual,actual_fill_count=0)['action']=='OBSERVE'
    with pytest.raises(ValueError):runtime_contrast(bundle,plan,rows,{'start':200,'stop':201},selection)
    altered=deepcopy(roles);altered['candidates'][0]['formula']='ctx.close(0)'
    with pytest.raises(ValueError,match='SOURCE'):contrast_role(bundle,altered)


@pytest.mark.parametrize('positive,components,fills,delta,expected',[
    (False,1,2,2000,'FACTOR_SEARCH'),(True,2,2,2000,'COMBINATION'),(True,1,2,2000,'OBSERVE'),
    (False,2,0,2000,'OBSERVE'),(False,2,2,500,'OBSERVE')])
def test_runtime_route_is_bounded_hypothesis_and_never_promotes_live(positive,components,fills,delta,expected):
    # Explicit algebraic fixtures test the decision policy, not observed returns.
    pair={'policy':'runtime-one-role-contrast-v1','scope':'RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT',
        'real_alpha_qualified':False,'live_qualified':False,'selection':{
            'target_role':'STOP_LOSS','reference_paths_positive':positive,'component_count':components},
        'trials':[{'label':'baseline','disabled_role':None,'header':{'metrics':{
            'initial_equity':1000000,'net_profit':100,'total_fees':20,'trade_count':2}}},
            {'label':'without_role','disabled_role':'STOP_LOSS','header':{'metrics':{'net_profit':100+delta}}}]}
    result=decision(pair,actual_fill_count=fills)
    assert result['action']==expected and not result['real_alpha_qualified']
    assert 'requires' in result['interpretation'].lower()


def window():
    binding,_,seed,_=dates();expected=[];sessions=[]
    for index in range(MINIMUM_SESSIONS):
        session=deepcopy(seed[0]);offset=timedelta(days=index)
        for field in ('open_time','close_time','created_at'):session[field]+=offset
        session['receipt']['open_time']=session['open_time'].isoformat()
        session['receipt']['observed_at']=session['close_time'].isoformat()
        expected.append({'trading_date':session['open_time'].date(),'open_at':session['open_time'],'close_at':session['close_time']})
        sessions.append(session)
    return binding,expected,sessions,sessions[-1]['created_at']+timedelta(seconds=1)


@pytest.mark.parametrize('fault',[None,'only_two','incomplete','controlled','same_date','ineligible','future'])
def test_extended_window_cannot_relabel_bootstrap_or_short_trial_as_feedback(fault):
    binding,expected,sessions,now=window()
    if fault=='only_two':expected=expected[:2];sessions=sessions[:2]
    elif fault=='incomplete':sessions.pop()
    elif fault=='controlled':binding['body']['clock_evidence']='CONTROLLED_HISTORICAL_FIXTURE'
    elif fault=='same_date':expected[1]['trading_date']=expected[0]['trading_date']
    elif fault=='ineligible':sessions[1]['receipt']['eligible_runtime_session']=False
    elif fault=='future':now=sessions[-1]['close_time']-timedelta(seconds=1)
    assert bool(window_reason(binding,expected,sessions,now))==bool(fault)
