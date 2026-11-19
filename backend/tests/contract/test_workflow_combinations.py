import asyncio
from copy import deepcopy

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.combinations import build_combinations,components
from platforms.workflow_hub.domain.role_factors import evaluate_proposals,ROLES
from platforms.workflow_hub.domain.study import study_plan
from tests.contract.test_workflow_role_factors import inputs
from tests.workflow_support import FixtureProposalProvider


def body():
    plan=study_plan(300);rows=inputs()[:240]
    _,proposals=asyncio.run(FixtureProposalProvider().generate({}))
    for proposal in list(proposals['proposals']):
        proposals['proposals'].append({**proposal,'formula':'('+proposal['formula']+') + ctx.close(0) / ctx.sma(7)'})
    result=evaluate_proposals(proposals,rows,plan)
    result.update(plan_hash=canonical_hash(plan),snapshot_hash='a'*64)
    assert len(result['candidates'])==8
    return result,rows,plan


def test_finite_distinct_compositions_keep_frozen_training_mappings():
    roles,rows,plan=body();combinations=build_combinations(roles,plan)
    assert 1<len(combinations)<=8
    assert len({item['combination_hash'] for item in combinations})==len(combinations)
    lookup={item['candidate_hash']:item for item in roles['candidates']}
    for item in combinations:
        assert set(item['descriptor']['roles'])==set(ROLES)
        for entries in item['descriptor']['roles'].values():
            assert sum(entry['weight'] for entry in entries)==1
            for entry in entries:assert entry['mapping']==lookup[entry['candidate_hash']]['mapping']
        assert set(components(item,roles['candidates'],rows))==set(ROLES)


@pytest.mark.parametrize('change',['hash','weight','missing','formula','mapping'])
def test_whole_composition_rejects_changed_dependency_or_invalid_weights(change):
    roles,rows,plan=body();item=deepcopy(build_combinations(roles,plan)[0]);candidates=deepcopy(roles['candidates'])
    if change=='hash':item['combination_hash']='0'*64
    elif change=='weight':item['descriptor']['roles']['ENTRY'][0]['weight']=2
    elif change=='missing':candidates=[c for c in candidates if c['role']!='STOP_LOSS']
    elif change=='formula':
        for c in candidates:c['formula']='ctx.close(0)'
    else:
        for c in candidates:c['mapping']['mean']+=1
    if change=='weight':item['combination_hash']=canonical_hash(item['descriptor'])
    with pytest.raises(ValueError):components(item,candidates,rows)
