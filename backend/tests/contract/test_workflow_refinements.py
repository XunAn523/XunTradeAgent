from copy import deepcopy

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.bundles import assemble,research_backtests
from platforms.workflow_hub.domain.combinations import build_combinations
from platforms.workflow_hub.domain.refinements import ablate,route,reweight_combination
from tests.contract.test_workflow_combinations import body


def controlled_report_fixture(*,weak):
    roles,rows,plan=body();roles['proposal_origin']='DETERMINISTIC_FIXTURE'
    # Explicit controlled report values for routing. This is not evidence of
    # realized alpha, and the role/strategy engine is separately exercised below.
    for candidate in roles['candidates']:
        for phase in ('train','selection'):candidate['role_reports'][phase]['metrics']['net_profit']=1.
        if weak and candidate['role']=='ENTRY':candidate['role_reports']['selection']['metrics']['net_profit']=-1.
    combos=build_combinations(roles,plan)
    blended=next(item for item in combos if item['policy']=='EQUAL_TOP_TWO')
    design={'scope':'SYNTHETIC_TECHNICAL','plan':plan,'plan_hash':canonical_hash(plan),'snapshot_hash':roles['snapshot_hash']}
    bundle=assemble({'role_result_hash':canonical_hash(roles),'plan_hash':design['plan_hash'],
        'snapshot_hash':design['snapshot_hash'],'combinations':[blended]},roles,design)[0]
    trial=research_backtests([bundle],rows,plan)['trials'][0]
    contrast=ablate(bundle,rows,plan,trial['selection']['report_hash'])
    base=trial['selection']['header']['metrics']['net_profit']
    for item in contrast['trials']:item['header']['metrics']['net_profit']=base+(10000 if item['role']=='ENTRY' else 0)
    return bundle,roles,trial,contrast


@pytest.mark.parametrize('weak,action',[(True,'FACTOR_SEARCH'),(False,'COMBINATION')])
def test_predeclared_scoped_contrasts_route_to_one_role_or_reweighting(weak,action):
    bundle,roles,trial,contrast=controlled_report_fixture(weak=weak)
    decision=route(trial,bundle,roles,contrast)
    assert decision['action']==action and decision['target_role']=='ENTRY'
    assert decision['feedback_scope']=='TRAIN_AND_SELECTION_ONLY' and not decision['real_alpha_qualified']
    changed=reweight_combination(bundle['body']['combination'],'ENTRY')
    before=deepcopy(bundle['body']['combination']['descriptor']);after=deepcopy(changed['descriptor'])
    original_entries=before['roles'].pop('ENTRY');changed_entries=after['roles'].pop('ENTRY')
    assert before==after and changed['combination_hash']!=bundle['body']['combination']['combination_hash']
    assert [{k:v for k,v in item.items() if k!='weight'} for item in original_entries]==[{k:v for k,v in item.items() if k!='weight'} for item in changed_entries]


def test_holdout_feedback_missing_evidence_and_nonfinite_values_are_blocked():
    bundle,roles,trial,contrast=controlled_report_fixture(weak=False)
    incomplete=deepcopy(contrast);incomplete['trials'].pop()
    assert route(trial,bundle,roles,incomplete)['action']=='OBSERVE'
    bad=deepcopy(contrast);bad['scope']='HOLDOUT'
    with pytest.raises(ValueError,match='AUTHORITY'):route(trial,bundle,roles,bad)
    bad=deepcopy(contrast);bad['trials'][0]['header']['metrics']['net_profit']=float('nan')
    with pytest.raises(ValueError,match='NONFINITE'):route(trial,bundle,roles,bad)
