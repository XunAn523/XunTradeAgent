import json
from pathlib import Path
import os
import pytest
from tests.integration.test_mining_worker import worker,logs
from platforms.factor_hub.domain.mining_contracts import MiningRequest,PublishRevision
from platforms.factor_hub.application.factor_library import FactorLibrary
from platforms.factor_hub.domain.registered_evaluation import evaluate_formula

@pytest.mark.integration
async def test_real_qualified_rl_durable_validation_publication_reuse_and_holdout_guard(fresh_database_url,f1_fixture,tmp_path):
    if not os.getenv('XUNTRADE_ALPHA_PYTHON'):pytest.skip('Requires explicitly configured qualified optional runtime')
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    library=FactorLibrary(repository,artifacts,f1_fixture.snapshots)
    try:
        request=MiningRequest(snapshot_id=f1_fixture.snapshot['snapshot_id'],research_series_id='qualified-alpha-acceptance',
            engine_id='alpha_master_rl_qualified_v1',alpha={'steps':4,'batch_size':8,'formula_length':6},
            budget={'max_attempts':32,'max_seconds':120,'max_memory_mb':1024})
        run=await repository.create(request,'qualified-alpha-acceptance');assert await instance.run_once()
        completed=await repository.get(run['run_id']);assert completed['state']=='SUCCEEDED',(completed,logs(tmp_path))
        assert completed['trial_count']==32
        searched=await library._search_for_run(completed);execution=searched['alpha_execution']
        assert execution['initial_parameters_sha256']!=execution['final_parameters_sha256']
        assert execution['input_scope']=='TRAIN_VALIDATION_ONLY'
        candidates=[t for t in searched['attempts'] if t['state']=='CANDIDATE']
        assert candidates and all(t['valid_mask'][0] is False for t in candidates)
        assert completed['summary']['validated_count']>=1,(completed['summary'],[(t['state'],t.get('reason'),t.get('selection',{}).get('reasons')) for t in searched['attempts']])
        reference=next(r for r in completed['summary']['registered'] if r['passed'])
        publication=PublishRevision(**{k:reference[k] for k in ('factor_id','revision','validation_report_id')})
        receipt=await library.publish(publication,'qualified-alpha-publication')
        assert receipt['state']=='PUBLISHED'
        row,evidence=await library.load_reference(str(publication.factor_id),publication.revision)
        result=await library.evaluate(str(publication.factor_id),publication.revision,snapshot_id=f1_fixture.snapshot['snapshot_id'])
        assert result['reference']['factor_id']==str(publication.factor_id)
        expected=evaluate_formula(json.loads(row['execution_definition']) if isinstance(row['execution_definition'],str) else row['execution_definition'],tuple(b.to_dict() for b in f1_fixture.bars))
        assert result['values']==list(expected.values)
        # Reuse the published revision through the actual strategy authoring and
        # research runtime, which must resolve the registered evaluator.
        from apps.api.tests.test_user_strategy_authoring_api import _source
        from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
        from platforms.strategy_hub.application.runtime_service import UserStrategyRuntimeService
        authoring=PostgresUserStrategyAuthoringService(fresh_database_url,factor_library=library)
        runtime=UserStrategyRuntimeService(database_url=fresh_database_url,authoring=authoring,snapshots=f1_fixture.snapshots,factor_library=library)
        try:
            text=_source().replace('EQUITY:SSE:600519','EQUITY:CN.SSE:600519').replace('development-profile',f1_fixture.snapshot['provenance']['data_use']['data_profile_id'])
            text=text.replace('inputs={"ema_fast": 6, "ema_slow": 20}', 'inputs='+repr({'factors':{'alpha':{'factor_id':str(publication.factor_id),'revision':publication.revision}}}))
            text=text.replace('ctx.close > ctx.ema(20)',"ctx.factor('alpha') > -100000").replace('ctx.close < ctx.ema(20)','False')
            strategy=(await authoring.create('Qualified Alpha fixed revision'))['strategy_id']
            await authoring.save_draft(strategy,text);assert (await authoring.validate(strategy))['draft']['validation_state']=='VALIDATED'
            published=await authoring.publish(strategy)
            frozen=published['revisions'][0]['canonical_definition']['runtime_contract']['factor_references']['alpha']
            assert frozen['factor_id']==str(publication.factor_id) and frozen['revision']==publication.revision
            signal=await runtime.evaluate(strategy,1,snapshot_id=f1_fixture.snapshot['snapshot_id'],as_of=f1_fixture.bars[100].close_time,
                position={'context_id':'research','version':'v1','quantity':0,'cash':100000},idempotency_key='qualified-alpha-fixed-strategy')
            assert signal['result']['state']=='SUCCEEDED' and signal['result']['factor_context']['alpha']==expected.values[100]
        finally:await runtime.close();await authoring.close()
        await repository.close()
        assert (await repository.get(run['run_id']))==completed
        retry=await repository.create(request,'qualified-alpha-acceptance');assert retry['run_id']==run['run_id']
        repeated=await repository.create(request.model_copy(update={'research_series_id':'same-input-not-a-new-holdout'}),'qualified-alpha-repeat')
        assert await instance.run_once();again=await repository.get(repeated['run_id'])
        assert again['state']=='SUCCEEDED' and again['summary']['validated_count']==0
        assert again['summary']['independent_validation_state']=='REJECTED'
    finally:await artifacts.close();await repository.close()

@pytest.mark.integration
async def test_qualified_optional_runtime_wall_budget_cannot_publish_partial_results(fresh_database_url,f1_fixture,tmp_path):
    if not os.getenv('XUNTRADE_ALPHA_PYTHON'):pytest.skip('Requires explicitly configured qualified optional runtime')
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    try:
        request=MiningRequest(snapshot_id=f1_fixture.snapshot['snapshot_id'],research_series_id='qualified-alpha-wall-budget',
            engine_id='alpha_master_rl_qualified_v1',alpha={'steps':2,'batch_size':8,'formula_length':6},
            budget={'max_attempts':16,'max_seconds':.1,'max_memory_mb':1024})
        run=await repository.create(request,'qualified-alpha-wall-budget');assert await instance.run_once()
        result=await repository.get(run['run_id']);assert result['state']=='BUDGET_EXHAUSTED',(result,logs(tmp_path))
        pool=await repository.pool();assert await pool.fetchval('select count(*) from factor.factor_revisions')==0
    finally:await artifacts.close();await repository.close()
