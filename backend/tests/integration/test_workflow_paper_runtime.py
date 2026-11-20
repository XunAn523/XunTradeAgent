"""Real finance and CH, explicit controlled-history exclusion from elapsed proof."""
from decimal import Decimal

import pytest

from platforms.workflow_hub.application.paper_runtime import BundlePaperRuntime
from platforms.workflow_hub.domain.contracts import Stage
from platforms.workflow_hub.application.worker import WorkflowWorker
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.integration.test_workflow_paper_routing import bundle_routing,process
from tests.workflow_support import technical_pipeline,pump_until


async def test_reconciliation_replays_actual_ledger_and_excludes_fixture_dates(bundle_routing,f1_fixture):
    f=bundle_routing;service=BundlePaperRuntime(f.repo,f1_fixture.snapshots,writer=f.matcher.writer)
    try:
        for index in range(3):assert (await process(f,index))['state']=='SUCCEEDED'
        report=await service.reconcile(f.run_id)
        readonly=await service.reconcile(f.run_id,read_only=True)
        assert readonly['financial']==report['financial'] and readonly['sessions']==report['sessions']
        assert len(report['financial']['points'])==3 and report['financial']['fill_count']>=1
        assert Decimal(report['financial']['cash'])==await f.pool.fetchval('select available_cash from trading.account_balances where account_id=$1::uuid',f.account_id)
        result=await service.execute({'run_id':f.run_id,'generation':0})
        assert result.disposition=='OBSERVE' and result.reason=='CONTROLLED_HISTORY_IS_NOT_ELAPSED_RUNTIME'
        assert await f.pool.fetchval("select count(*) from workflow.research_results where kind='PAPER_RUNTIME'")==0
        await f.pool.execute('update trading.account_balances set available_cash=available_cash+1 where account_id=$1::uuid',f.account_id)
        assert (await service.execute({'run_id':f.run_id,'generation':0})).reason=='PAPER_FINANCIAL_RECONCILIATION_REQUIRED'
    finally:await service.close()


async def test_real_current_qualification_bootstraps_without_fake_elapsed_dates(dispatch_environment,tmp_path,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'));monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    async with technical_pipeline(dispatch_environment,tmp_path) as f:
        await pump_until(f,'PAPER_RUNNING')
        active=await f.repo.get_run(f.run['run_id'])
        step=next(row for row in await f.repo.steps(f.run['run_id']) if row['step_id']==active['current_step_id'])
        worker,record=await kafka_delivery(dispatch_environment,'workflow',step['dispatch_id'],f.handlers['workflow'])
        try:await worker.process(record)
        finally:await worker.repository.close()
        current=await f.repo.get_run(f.run['run_id'])
        assert current['state']=='OBSERVING' and current['reason']=='PAPER_ACTUAL_TRADING_DATES_PENDING'
        pool=await f.repo.pool();targets=await pool.fetch('select * from workflow.paper_targets')
        assert len(targets)<=1
        if targets:
            import json
            assert json.loads(targets[0]['body'])['origin']=='BOOTSTRAP_SEED_NOT_RUNTIME_SESSION'
            assert targets[0]['recorded_at']>=targets[0]['decision_close']
        assert await pool.fetchval('select count(*) from trading.orders')==0
        assert await pool.fetchval('select count(*) from workflow.paper_sessions')==0


async def test_controlled_time_gate_transport_retains_zero_actual_days_and_real_ch(bundle_routing,f1_fixture,dispatch_environment,monkeypatch):
    from platforms.workflow_hub.application.dependencies import DependencyNotifications
    f=bundle_routing;service=BundlePaperRuntime(f.repo,f1_fixture.snapshots,writer=f.matcher.writer)
    # Explicit server-controlled time-gate substitute isolates the report/CH/Kafka
    # success branch. The frozen binding and report retain CONTROLLED history;
    # this is not actual-date, model, or independent-qualification evidence.
    monkeypatch.setattr('platforms.workflow_hub.application.paper_runtime.runtime_dates',lambda *args:None)
    try:
        for index in range(3):assert (await process(f,index))['state']=='SUCCEEDED'
        async def deliver(kind,identifier,handler):
            worker,_=await kafka_delivery(dispatch_environment,kind,str(identifier),handler)
            await worker.repository.close()
        for row in await f.pool.fetch('select projection_id from workflow.paper_sessions'):
            task=await f.pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",str(row['projection_id']))
            await deliver('projection',task,service.results.analytics.project)
        async with f.pool.acquire() as c,c.transaction():
            await f.repo._new_step(c,f.run_id,0,Stage.PAPER_RUNNING,dispatch=True)
            await c.execute("update workflow.runs set state='QUEUED' where run_id=$1::uuid",f.run_id)
        handler=WorkflowWorker(f.repo,{Stage.PAPER_RUNNING:service.execute})
        async def current_step():
            run=await f.repo.get_run(f.run_id)
            return next(row for row in await f.repo.steps(f.run_id) if row['step_id']==run['current_step_id'])
        await deliver('workflow',(await current_step())['dispatch_id'],handler.execute)
        saved=await service.results.get(f.run_id,0,'PAPER_RUNTIME')
        assert saved and saved['projection_state']!='READY'
        assert saved['metadata']['actual_session_count']==0 and saved['metadata']['observed_session_count']==3
        task=await f.pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",saved['projection_id'])
        await deliver('projection',task,service.results.analytics.project)
        wake=await f.pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='workflow-wake' and payload->>'projection_id'=$1",saved['projection_id'])
        await deliver('workflow-wake',wake,DependencyNotifications(f.repo).execute)
        await deliver('workflow',(await current_step())['dispatch_id'],handler.execute)
        assert (await f.repo.get_run(f.run_id))['stage']=='RECONCILIATION'
        verified=await service.results.get(f.run_id,0,'PAPER_RUNTIME',include_series=True)
        assert len(verified['body']['series']['nav'])==3
        assert verified['metadata']['clock_evidence']=='CONTROLLED_HISTORICAL_FIXTURE'
    finally:await service.close()
