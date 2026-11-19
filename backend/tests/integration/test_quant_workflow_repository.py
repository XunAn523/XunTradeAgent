import asyncio
import pytest

from platforms.workflow_hub.adapters.repository import WorkflowRepository, WorkflowConflict
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import Stage, StageResult, WorkflowRequest


def plan(**changes):
    return WorkflowRequest.model_validate({'instrument_id':'EQUITY:CN.SSE:600519',**changes})


async def grant(repository, run_id):
    run=await repository.get_run(run_id)
    step=next(step for step in await repository.steps(run_id) if step['step_id']==run['current_step_id'])
    dispatch=await repository.get(step['dispatch_id'])
    for _ in range(40):
        current=await repository.claim(step['dispatch_id'],'workflow','test-worker',generation=dispatch['generation'])
        if current is not None:return current
        if dispatch['state'] in {'SUCCEEDED','DEAD'}:return None
        # Real server eligibility/clock boundary; never force a lease in this helper.
        await asyncio.sleep(.05)
    return None


async def test_workflow_atomic_creation_and_replayed_stage(fresh_database_url):
    repo=WorkflowRepository(fresh_database_url)
    calls=[]
    async def data(context):
        calls.append(context['step_id'])
        return StageResult(disposition='ADVANCE',reason='CONTROLLED_STAGE_RECEIPT')
    try:
        runs=await asyncio.gather(*(repo.create(plan(),'concurrent-create') for _ in range(4)))
        identifier=runs[0]['run_id']
        assert {run['run_id'] for run in runs}=={identifier}
        with pytest.raises(WorkflowConflict):
            await repo.create(plan(mode='synthetic_paper'),'concurrent-create')
        current=await grant(repo,identifier)
        worker=WorkflowWorker(repo,{Stage.DATA_CHECK:data})
        await worker.execute(current)
        await worker.execute(current)
        assert len(calls)==1
        assert (await repo.get_run(identifier))['stage']=='RESEARCH_DESIGN'
        steps=await repo.steps(identifier)
        assert len(steps)==2 and steps[0]['result_hash']
        pool=await repo.pool()
        assert await pool.fetchval("select count(*) from core.dispatch_tasks where kind='workflow'")==2
        assert await pool.fetchval("select count(*) from core.outbox_events where event_type='workflow.quant.execute.v1'")==2
        with pytest.raises(Exception,match='immutable'):
            await pool.execute("update workflow.runs set request='{}' where run_id=$1::uuid",identifier)
        with pytest.raises(Exception,match='immutable'):
            await pool.execute("update workflow.steps set result='{}' where step_id=$1::uuid",steps[0]['step_id'])
    finally:await repo.close()


async def test_wait_resume_pause_and_cancel_preserve_budget(fresh_database_url):
    repo=WorkflowRepository(fresh_database_url)
    try:
        run=await repo.create(plan(),'waiting-resume')
        first=await grant(repo,run['run_id'])
        await WorkflowWorker(repo,{}).execute(first)
        assert (await repo.get_run(run['run_id']))['state']=='WAITING'
        await repo.finish(str(first['dispatch_id']),str(first['lease_token']),completed=True)
        resumed=await repo.control(run['run_id'],'resume')
        assert resumed['stage_attempts']==1
        second=await grant(repo,run['run_id'])
        assert second['dispatch_id']!=first['dispatch_id']
        await repo.begin(second)
        await repo.control(run['run_id'],'pause')
        await repo.complete(second,StageResult(disposition='ADVANCE',reason='CONTROLLED_RECEIPT'))
        paused=await repo.get_run(run['run_id'])
        assert paused['state']=='PAUSED' and paused['stage']=='RESEARCH_DESIGN'
        assert (await repo.steps(run['run_id']))[-1]['dispatch_id'] is None
        await repo.control(run['run_id'],'resume')
        assert (await repo.steps(run['run_id']))[-1]['dispatch_id'] is not None
        third=await grant(repo,run['run_id'])
        await repo.begin(third)
        await repo.control(run['run_id'],'cancel')
        assert not await repo.complete(third,StageResult(disposition='ADVANCE',reason='LATE_RESULT'))
        assert (await repo.get_run(run['run_id']))['state']=='CANCELLED'
        assert len(await repo.steps(run['run_id']))==2
        outcomes=await (await repo.pool()).fetch('select state from workflow.attempts order by created_at')
        assert [row['state'] for row in outcomes]==['WAIT','ADVANCE','IGNORED']
    finally:await repo.close()


async def test_expired_owner_and_old_dispatch_cannot_advance(fresh_database_url):
    repo=WorkflowRepository(fresh_database_url)
    try:
        run=await repo.create(plan(),'expired-lease')
        first=await grant(repo,run['run_id']);await repo.begin(first)
        await (await repo.pool()).execute("update core.dispatch_tasks set lease_until=clock_timestamp()-interval '1 second',next_delivery_at=clock_timestamp()-interval '1 second' where dispatch_id=$1",first['dispatch_id'])
        await repo.recover_due()
        assert await repo.claim(str(first['dispatch_id']),'workflow','old',generation=0) is None
        second=await grant(repo,run['run_id']);await repo.begin(second)
        with pytest.raises(RuntimeError,match='expired'):
            await repo.complete(first,StageResult(disposition='ADVANCE',reason='OLD'))
        await repo.complete(second,StageResult(disposition='ADVANCE',reason='RECOVERED'))
        assert (await repo.get_run(run['run_id']))['stage_attempts']==2
        states=await (await repo.pool()).fetch('select state from workflow.attempts order by created_at')
        assert [r['state'] for r in states]==['INTERRUPTED','ADVANCE']
    finally:await repo.close()


async def test_attempt_budget_is_not_reset_by_resume(fresh_database_url):
    repo=WorkflowRepository(fresh_database_url)
    try:
        run=await repo.create(plan(budget={'max_stage_attempts':1}),'small-budget')
        first=await grant(repo,run['run_id']);await WorkflowWorker(repo,{}).execute(first)
        await repo.control(run['run_id'],'resume')
        second=await grant(repo,run['run_id']);assert await repo.begin(second) is None
        assert (await repo.get_run(run['run_id']))['state']=='BUDGET_EXHAUSTED'
        assert (await repo.get_run(run['run_id']))['stage_attempts']==1
    finally:await repo.close()


async def test_refinement_requires_scoped_parent_stage_and_fixed_plan(fresh_database_url):
    repo=WorkflowRepository(fresh_database_url)
    try:
        run=await repo.create(plan(),'reject-fake-refinement')
        current=await grant(repo,run['run_id']);await repo.begin(current)
        with pytest.raises(WorkflowConflict,match='authority'):
            await repo.complete(current,StageResult(disposition='REFINE_FACTORS',reason='CONTROLLED_REJECTION',references={
                'refinement_plan_id':'00000000-0000-0000-0000-000000000000','refinement_plan_hash':'0'*64}))
        assert (await repo.get_run(run['run_id']))['generation']==0
        assert len(await repo.steps(run['run_id']))==1
    finally:await repo.close()
