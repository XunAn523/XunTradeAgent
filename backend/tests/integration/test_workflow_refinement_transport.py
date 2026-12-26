import pytest

from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.workflow_support import technical_pipeline,pump_until,FixtureProposalProvider


async def test_real_scoped_ablation_freezes_bundle_before_any_holdout(dispatch_environment,tmp_path,monkeypatch):
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'archives'))
    monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    async with technical_pipeline(dispatch_environment,tmp_path) as f:
        current=await pump_until(f,'INDEPENDENT_VALIDATION')
        assert current['generation']==0 and f.provider.calls==1
        pool=await f.repo.pool()
        result=await f.results.get(f.run['run_id'],0,'BUNDLE_ATTRIBUTION',include_series=True)
        assert len(result['metadata']['trials'])==4
        assert result['metadata']['decision']['action']=='FREEZE'
        assert await pool.fetchval('select sum(trial_count) from workflow.backtest_admissions')==7
        assert await pool.fetchval('select count(*) from workflow.strategy_selections')==1
        assert await pool.fetchval('select holdout_bundle_hash from workflow.study_designs') is None
        assert await pool.fetchval('select count(*) from trading.orders')==0


class TwoPerRole(FixtureProposalProvider):
    async def generate(self,prompt):
        metadata,response=await super().generate(prompt)
        for item in list(response['proposals']):response['proposals'].append({**item,'formula':'('+item['formula']+') + ctx.close(0) / ctx.sma(7)'})
        if self.calls>1:
            assert prompt['authorized_research_feedback']['scope']=='TRAIN_AND_SELECTION_ONLY'
            assert prompt['holdout_values']=='NOT_PROVIDED'
            for item in response['proposals']:
                if item['role']==prompt['authorized_research_feedback']['target_role']:
                    item['formula']='('+item['formula']+') + ctx.close(0) / ctx.sma(9)'
        return metadata,response


@pytest.mark.parametrize('action',['FACTOR_SEARCH','COMBINATION'])
async def test_controlled_decision_creates_child_and_real_kafka_rebacktests(action,dispatch_environment,tmp_path,monkeypatch):
    """Controlled decision fixture tests dispatch/lineage, not causal discovery."""
    import platforms.workflow_hub.application.combinations as combination_application
    import platforms.workflow_hub.application.research_feedback as feedback_application
    original_build=combination_application.build_combinations
    def one_predeclared_blend(roles,plan,**kwargs):
        candidates=original_build(roles,plan)
        return [next(item for item in candidates if item['policy']=='EQUAL_TOP_TWO')]
    monkeypatch.setattr(combination_application,'build_combinations',one_predeclared_blend)
    original_route=feedback_application.route
    def controlled(trial,bundle,roles,contrast):
        decision=original_route(trial,bundle,roles,contrast)
        return {**decision,'action':action,'target_role':'ENTRY','reason':'CONTROLLED_ROUTING_FIXTURE',
            'decision_fixture':'EXPLICIT_SERVER_CONTROLLED_TEST_NOT_REAL_DISCOVERY'}
    monkeypatch.setattr(feedback_application,'route',controlled)
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'archives'))
    monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    async with technical_pipeline(dispatch_environment,tmp_path,TwoPerRole()) as f:
        current=await pump_until(f,'ATTRIBUTION',generation=1)
        assert current['generation']==1
        pool=await f.repo.pool()
        plans=await pool.fetch('select action,body_hash from workflow.refinement_plans')
        assert len(plans)==1 and plans[0]['action']==action
        old=await f.results.get(f.run['run_id'],0,'ROLE_EVALUATION',include_series=True)
        new_combo=await f.combinations.get(f.run['run_id'],1)
        original_combo=await f.combinations.get(f.run['run_id'],0)
        if action=='COMBINATION':
            assert f.provider.calls==1
            assert new_combo['body']['role_result_hash']==old['result_hash']
            before=original_combo['body']['combinations'][0]['descriptor']['roles']
            after=new_combo['body']['combinations'][0]['descriptor']['roles']
            for role in before:
                if role!='ENTRY':assert before[role]==after[role]
                assert [entry['candidate_hash'] for entry in before[role]]==[entry['candidate_hash'] for entry in after[role]]
        else:
            assert f.provider.calls==2
            new=await f.results.get(f.run['run_id'],1,'ROLE_EVALUATION',include_series=True)
            assert new['metadata']['changed_role']=='ENTRY'
            assert new['metadata']['parent_role_result_hash']==old['result_hash']
            assert not new['metadata']['refinement_no_new_hypothesis']
            assert {item['candidate_hash'] for item in old['metadata']['candidates'] if item['role']!='ENTRY'}=={item['candidate_hash'] for item in new['metadata']['candidates'] if item['role']!='ENTRY'}
        child=await f.results.get(f.run['run_id'],1,'BUNDLE_BACKTEST',include_series=True)
        assert len(child['metadata']['trials'])==1
        assert await pool.fetchval('select sum(trial_count) from workflow.backtest_admissions')==10
        assert await pool.fetchval('select holdout_bundle_hash from workflow.study_designs') is None
        assert await pool.fetchval('select count(*) from trading.orders')==0
