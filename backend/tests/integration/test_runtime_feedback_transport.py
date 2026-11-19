"""Real ownership/budget/notification checks; no future-date or paid-call claims."""
import pytest

from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.application.bundle_research import admit_backtests
from platforms.workflow_hub.application.runtime_feedback import RuntimeFeedbackService
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import Stage,StageResult
from tests.integration.test_quant_workflow_repository import grant
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.integration.test_workflow_paper_routing import bundle_routing,process
from tests.workflow_support import synthetic_study,technical_pipeline,pump_until


async def test_runtime_pair_admission_is_idempotent_and_keeps_original_twenty_four_ceiling(fresh_database_url,tmp_path):
    f=await synthetic_study(fresh_database_url,tmp_path/'input');pool=await f.repo.pool()
    try:
        # Controlled admission fixtures represent already consumed research slots.
        for kind,count in [('RESEARCH',16),('ABLATION',4),('INDEPENDENT',1)]:
            await pool.execute('''insert into workflow.backtest_admissions(admission_id,run_id,generation,kind,trial_count,input_hash)
                values($1::uuid,$2::uuid,0,$3,$4,$5)''',new_uuid7(),f.run['run_id'],kind,count,'a'*64)
        async with pool.acquire() as c,c.transaction():
            await f.repo._new_step(c,f.run['run_id'],0,Stage.RECONCILIATION,dispatch=True)
            await c.execute("update workflow.runs set state='QUEUED' where run_id=$1::uuid",f.run['run_id'])
        design=await pool.fetchval('select plan from workflow.study_designs where run_id=$1::uuid',f.run['run_id'])
        import json
        design=json.loads(design)
        async def handler(context):
            assert await admit_backtests(f.repo,context,'RUNTIME',2,'b'*64,design)
            assert await admit_backtests(f.repo,context,'RUNTIME',2,'b'*64,design)
            assert not await admit_backtests(f.repo,context,'RUNTIME',2,'c'*64,design)
            with pytest.raises(ValueError,match='count changed'):
                await admit_backtests(f.repo,context,'RUNTIME',3,'b'*64,design)
            return StageResult(disposition='OBSERVE',reason='CONTROLLED_RUNTIME_BUDGET_CHECK')
        await WorkflowWorker(f.repo,{Stage.RECONCILIATION:handler}).execute(await grant(f.repo,f.run['run_id']))
        assert await pool.fetchval('select sum(trial_count) from workflow.backtest_admissions')==23
        assert await pool.fetchval("select count(*) from workflow.backtest_admissions where kind='RUNTIME'")==1
        service=RuntimeFeedbackService(f.repo,f.snapshots)
        try:
            result=await service.execute({'run_id':f.run['run_id'],'generation':0})
            assert result.reason=='RECONCILED_PAPER_WINDOW_REQUIRED'
        finally:await service.close()
    finally:await f.repo.close();await f.snapshots.close()


async def test_new_session_notifies_current_reconciliation_stage(bundle_routing):
    f=bundle_routing
    await f.pool.execute("update workflow.runs set stage='RECONCILIATION' where run_id=$1::uuid",f.run_id)
    assert (await process(f,0))['state']=='SUCCEEDED'
    assert await f.pool.fetchval("select payload->>'stage' from core.dispatch_tasks where kind='workflow-wake' order by created_at desc limit 1")=='RECONCILIATION'
    assert await f.pool.fetchval('select count(*) from workflow.runtime_feedback_plans')==0


async def test_controlled_evidence_substitute_exercises_contrast_projection_and_kafka(dispatch_environment,tmp_path,monkeypatch):
    from platforms.factor_hub.domain.mining_contracts import canonical_hash
    from platforms.workflow_hub.application.study import StudyDesignService
    from platforms.workflow_hub.application.refinement_plans import role_result
    from platforms.workflow_hub.domain.runtime_feedback import contrast_role
    from platforms.data_hub.domain.data_use import DataUse
    from tests.integration.test_kafka_dispatch import kafka_delivery
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'));monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    async with technical_pipeline(dispatch_environment,tmp_path) as f:
        await pump_until(f,'PAPER_RUNNING');pool=await f.repo.pool()
        service=RuntimeFeedbackService(f.repo,f.snapshots)
        try:
            identifier=await pool.fetchval('select binding_id from workflow.paper_bindings')
            async with pool.acquire() as c,c.transaction():binding=await service.runtime.router.authority(c,str(identifier))
            design=await StudyDesignService(f.repo,f.snapshots).get(f.run['run_id'])
            snapshot,rows=await f.snapshots.read_rows(design['snapshot_id'],DataUse.FACTOR)
            roles=await role_result(f.repo,service.results,f.run['run_id'],0)
            bundle={'bundle_hash':binding['bundle_hash'],'body':binding['bundle_body']}
            body={'version':'CONTROLLED_EVIDENCE_READER_SUBSTITUTE_NOT_ACTUAL_RUNTIME',
                'known_snapshot_id':snapshot['snapshot_id'],'known_snapshot_hash':snapshot['snapshot_hash'],
                'selection':contrast_role(bundle,roles['body']),'segment':{'start':180,'stop':182},
                'actual_fill_count':0,'actual_session_count':0,'clock_evidence':'CONTROLLED_HISTORICAL_FIXTURE',
                'real_alpha_qualified':False,'live_qualified':False}
            async def controlled(context):
                return {'body':body,'binding':binding,'root':roles,'rows':rows,'design':design,'bundle':bundle},None
            service.evidence=controlled
            async with pool.acquire() as c,c.transaction():
                await f.repo._new_step(c,f.run['run_id'],0,Stage.RECONCILIATION,dispatch=True)
                await c.execute("update workflow.runs set state='QUEUED' where run_id=$1::uuid",f.run['run_id'])
            f.handlers['workflow']=WorkflowWorker(f.repo,{Stage.RECONCILIATION:service.execute}).execute
            current=await grant(f.repo,f.run['run_id']);await f.handlers['workflow'](current)
            await f.repo.finish(str(current['dispatch_id']),str(current['lease_token']),completed=True)
            saved=await service.results.get(f.run['run_id'],0,'RUNTIME_CONTRAST')
            assert saved and saved['metadata']['actual_fill_count']==0
            assert saved['metadata']['decision']['action']=='OBSERVE'
            projection=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",saved['projection_id'])
            worker,_=await kafka_delivery(dispatch_environment,'projection',str(projection),service.results.analytics.project)
            await worker.repository.close()
            verified=await service.results.get(f.run['run_id'],0,'RUNTIME_CONTRAST',include_series=True)
            assert canonical_hash(verified['body'])==verified['result_hash']
            assert len(verified['metadata']['trials'])==2
            plan=await service.plan(f.run['run_id'])
            assert plan['body']['actual_session_count']==0
            with pytest.raises(Exception,match='immutable'):
                await pool.execute('delete from workflow.runtime_feedback_plans where run_id=$1::uuid',f.run['run_id'])
            wake=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='workflow-wake' and payload->>'projection_id'=$1",saved['projection_id'])
            worker,_=await kafka_delivery(dispatch_environment,'workflow-wake',str(wake),f.handlers['workflow-wake'])
            await worker.repository.close()
            active=await f.repo.get_run(f.run['run_id'])
            step=next(row for row in await f.repo.steps(f.run['run_id']) if row['step_id']==active['current_step_id'])
            worker,_=await kafka_delivery(dispatch_environment,'workflow',step['dispatch_id'],f.handlers['workflow'])
            await worker.repository.close()
            assert (await f.repo.get_run(f.run['run_id']))['state']=='COMPLETED'
            assert await pool.fetchval('select count(*) from workflow.campaign_members')==1
            assert await pool.fetchval('select count(*) from trading.orders')==0
        finally:await service.close()
