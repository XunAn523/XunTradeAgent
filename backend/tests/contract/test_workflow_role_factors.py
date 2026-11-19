import asyncio
from copy import deepcopy
from datetime import datetime,timezone

import pytest

from platforms.workflow_hub.domain.role_factors import compile_factor,vector,mapping,evaluate_proposals,ROLES,RISK
from platforms.workflow_hub.domain.study import study_plan
from platforms.workflow_hub.adapters.role_process import compute_roles
from scripts.synthetic_paper_feed import closed_bars
from tests.workflow_support import FixtureProposalProvider


def inputs():
    rows=[bar.to_dict() for bar in closed_bars(datetime.now(timezone.utc))[-300:]]
    return [{**row,'quality_status':'AVAILABLE'} for row in rows]


@pytest.mark.parametrize('formula',["__import__('os').system('whoami')",'ctx.close(-1)','ctx.close(31)',
    'ctx.sma(31)','ctx.position','ctx.factor("published")','lambda ctx:ctx.close(0)','ctx.close(0)>1','1e309','(ctx.close(0) ** 9)'])
def test_role_ir_rejects_code_future_refs_and_resource_violations(formula):
    with pytest.raises((ValueError,SyntaxError)):compile_factor(formula)


def test_append_future_preserves_past_and_mapping_uses_train_only():
    rows=inputs();ir=compile_factor('ctx.rsi(14) / 100 + ctx.close(1) / ctx.ema(10)')
    before=vector(ir,rows[:180]);after=vector(ir,rows)
    assert before==after[:180]
    segment=study_plan(300)['segments']['train']
    changed=after[:];changed[segment['stop']:]=[1e10]*(len(after)-segment['stop'])
    assert mapping(after,segment)==mapping(changed,segment)


def test_four_role_reports_use_real_positions_and_frozen_risk_bounds():
    rows=inputs();plan=study_plan(300)
    _,proposals=asyncio.run(FixtureProposalProvider().generate({}))
    result=evaluate_proposals(proposals,rows[:plan['research_prefix_stop']],plan)
    assert set(result['covered_roles'])==set(ROLES),result['rejections']
    for candidate in result['candidates']:
        assert not candidate['formal_factor_qualified']
        for name,report in candidate['role_reports'].items():
            assert report['metrics']['trade_count']>0
            decisions=result['series'][candidate['candidate_hash']+':'+name+':decisions']
            for decision in decisions:
                if decision['state']=='SUCCEEDED':assert 0<=decision['target_exposure']<=RISK['maximum_exposure']
    bad=deepcopy(proposals)
    for proposal in bad['proposals']:proposal['formula']='1 / 0'
    assert not evaluate_proposals(bad,rows[:240],plan)['covered_roles']


@pytest.mark.asyncio
async def test_independent_role_process_matches_and_enforces_wall_budget(tmp_path,monkeypatch):
    rows=inputs();plan=study_plan(300);_,proposals=await FixtureProposalProvider().generate({})
    payload={'proposals':proposals,'rows':rows[:240],'plan':plan}
    monkeypatch.setenv('AGENT_LLM_API_KEY','must-not-reach-compute')
    actual=await compute_roles('controlled-role-process',payload,tmp_path/'success')
    assert actual==evaluate_proposals(proposals,rows[:240],plan)
    with pytest.raises(ValueError,match='ROLE_COMPUTE_'):
        await compute_roles('controlled-role-timeout',payload,tmp_path/'timeout',seconds=.001)
