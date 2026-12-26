import pytest

from platforms.shared.adapters.analytics import AnalyticsUnavailable
from platforms.workflow_hub.application.model_proposals import ProposalService
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.application.dependencies import DependencyNotifications
from platforms.workflow_hub.adapters.research_results import ResearchResults
from platforms.workflow_hub.domain.contracts import Stage
from tests.integration.test_quant_workflow_repository import grant
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.workflow_support import synthetic_study,FixtureProposalProvider


async def test_roles_wait_for_real_ch_and_kafka_notification_then_advance(dispatch_environment,tmp_path,monkeypatch):
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'archives'))
    monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    f=await synthetic_study(dispatch_environment,tmp_path/'snapshots')
    provider=FixtureProposalProvider();proposals=ProposalService(f.repo,f.snapshots,provider)
    results=ResearchResults(f.repo)
    identifier=f.run['run_id'];pool=await f.repo.pool()
    async def deliver(kind,dispatch,handler):
        errors=[]
        async def checked(current):
            try:return await handler(current)
            except Exception as error:errors.append(type(error).__name__);raise
        worker,record=await kafka_delivery(dispatch_environment,kind,str(dispatch),checked)
        try:await worker.process(record)
        finally:await worker.repository.close()
        assert not errors,errors
    try:
        await proposals.authorize(identifier,'USER_ROLE_FIXTURE_AUTHORIZATION',10)
        worker=WorkflowWorker(f.repo,{Stage.FACTOR_SEARCH:proposals.stage})
        await deliver('workflow',(await f.repo.steps(identifier))[-1]['dispatch_id'],worker.execute)
        call=await proposals.get(identifier,0)
        assert call is not None,{'run':await f.repo.get_run(identifier),'steps':await f.repo.steps(identifier)}
        await deliver('model-proposal',call['dispatch_id'],proposals.execute)
        await deliver('workflow',(await f.repo.steps(identifier))[-1]['dispatch_id'],worker.execute)
        saved=await results.get(identifier,0,'ROLE_EVALUATION')
        assert saved['projection_state']=='PENDING' and (await f.repo.get_run(identifier))['stage']=='FACTOR_SEARCH'
        with pytest.raises(AnalyticsUnavailable):await results.get(identifier,0,'ROLE_EVALUATION',include_series=True)
        projection=saved['projection_id']
        dispatch=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",projection)
        await deliver('projection',dispatch,results.analytics.project)
        wake=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='workflow-wake' and aggregate_id=$1",identifier)
        await deliver('workflow-wake',wake,DependencyNotifications(f.repo).execute)
        await deliver('workflow',(await f.repo.steps(identifier))[-1]['dispatch_id'],worker.execute)
        assert (await f.repo.get_run(identifier))['stage']=='COMBINATION'
        verified=await results.get(identifier,0,'ROLE_EVALUATION',include_series=True)
        assert len(verified['metadata']['candidates'])==4 and provider.calls==1
        assert not any('series' in key for key in verified['metadata'])
        assert await pool.fetchval('select count(*) from trading.orders')==0
        from platforms.workflow_hub.application.combinations import CombinationService
        combinations=CombinationService(f.repo,f.snapshots)
        try:
            before=await f.repo.get_run(identifier)
            handler=WorkflowWorker(f.repo,{Stage.COMBINATION:combinations.execute})
            await deliver('workflow',(await f.repo.steps(identifier))[-1]['dispatch_id'],handler.execute)
            combo=await combinations.get(identifier,0)
            assert (await f.repo.get_run(identifier))['stage']=='ASSEMBLY_BACKTEST'
            assert len(combo['body']['combinations'])==1  # exactly one candidate per role
            assert combo['body']['role_result_hash']==verified['result_hash']
            assert await pool.fetchval('select count(*) from trading.versioned_backtest_runs')==0
            with pytest.raises(Exception,match='immutable'):
                await pool.execute("update workflow.combination_sets set body='{}' where set_id=$1::uuid",combo['set_id'])
        finally:await combinations.close()
        from platforms.workflow_hub.application.bundle_research import BundleResearchService,admit_backtests
        from platforms.workflow_hub.application.study import StudyDesignService
        research=BundleResearchService(f.repo,f.snapshots)
        try:
            handler=WorkflowWorker(f.repo,{Stage.ASSEMBLY_BACKTEST:research.execute})
            await deliver('workflow',(await f.repo.steps(identifier))[-1]['dispatch_id'],handler.execute)
            output=await results.get(identifier,0,'BUNDLE_BACKTEST')
            assert output['projection_state']=='PENDING'
            assert (await f.repo.get_run(identifier))['stage']=='ASSEMBLY_BACKTEST'
            projection=output['projection_id']
            dispatch=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",projection)
            await deliver('projection',dispatch,results.analytics.project)
            wake=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='workflow-wake' and payload->>'projection_id'=$1",projection)
            await deliver('workflow-wake',wake,DependencyNotifications(f.repo).execute)
            await deliver('workflow',(await f.repo.steps(identifier))[-1]['dispatch_id'],handler.execute)
            assert (await f.repo.get_run(identifier))['stage']=='ATTRIBUTION'
            verified_backtest=await results.get(identifier,0,'BUNDLE_BACKTEST',include_series=True)
            assert len(verified_backtest['metadata']['trials'])==1
            assert verified_backtest['metadata']['robustness']['slippage_bps_delta']==5
            assert await pool.fetchval('select sum(trial_count) from workflow.backtest_admissions')==3
            assert len(await research.bundles(identifier,0))==1
            assert await pool.fetchval('select count(*) from trading.orders')==0
            # Explicit controlled exhaustion of the cumulative ledger, no real extra
            # compute calls. One independent replay remains reserved.
            current=await grant(f.repo,identifier);context=await f.repo.begin(current)
            context['_lease']={'dispatch_id':str(current['dispatch_id']),'token':str(current['lease_token'])}
            design=await StudyDesignService(f.repo,f.snapshots).get(identifier)
            assert not await admit_backtests(f.repo,context,'ABLATION',21,'0'*64,design['plan'])
            assert await admit_backtests(f.repo,context,'ABLATION',20,'1'*64,design['plan'])
            assert not await admit_backtests(f.repo,context,'ABLATION',1,'2'*64,design['plan'])
            with pytest.raises(ValueError,match='kind'):
                await admit_backtests(f.repo,context,'INDEPENDENT',1,'3'*64,design['plan'])
            assert await pool.fetchval('select sum(trial_count) from workflow.backtest_admissions')==23
        finally:await research.close()
        with pytest.raises(Exception,match='immutable'):
            await pool.execute("update workflow.research_results set metadata='{}' where result_id=$1::uuid",saved['result_id'])
        # A new repository recovers manifests and the same verified CH content.
        from platforms.workflow_hub.adapters.repository import WorkflowRepository
        reopened=WorkflowRepository(dispatch_environment);reader=ResearchResults(reopened)
        try:assert (await reader.get(identifier,0,'ROLE_EVALUATION',include_series=True))['result_hash']==saved['result_hash']
        finally:await reader.close();await reopened.close()
    finally:await results.close();await f.repo.close();await f.snapshots.close()
