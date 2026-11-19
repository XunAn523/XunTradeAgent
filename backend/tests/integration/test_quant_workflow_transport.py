from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
import pytest

from apps.api.src.routers.workflows import router
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import Stage, StageResult, WorkflowRequest
from tests.integration.test_kafka_dispatch import dispatch_environment, kafka_delivery


async def test_actual_kafka_workflow_replay_and_reopened_repository(dispatch_environment):
    repo=WorkflowRepository(dispatch_environment)
    calls=[]
    async def controlled_data(context):
        calls.append(context['run_id'])
        return StageResult(disposition='ADVANCE',reason='CONTROLLED_DATA_RECEIPT')
    worker=WorkflowWorker(repo,{Stage.DATA_CHECK:controlled_data})
    try:
        run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519'),'actual-kafka-workflow')
        step=(await repo.steps(run['run_id']))[0]
        dispatch,record=await kafka_delivery(dispatch_environment,'workflow',step['dispatch_id'],worker.execute)
        try:
            await dispatch.process(record)
            assert calls==[run['run_id']]
        finally:await dispatch.repository.close()
        await repo.close()
        reopened=await repo.get_run(run['run_id'])
        assert reopened['stage']=='RESEARCH_DESIGN' and reopened['stage_attempts']==1
        assert len(await repo.steps(run['run_id']))==2
    finally:await repo.close()


async def test_http_commands_cannot_supply_stage_results_or_permissions(fresh_database_url):
    repo=WorkflowRepository(fresh_database_url)
    app=FastAPI();app.state.workflow_repository=repo;app.include_router(router)
    try:
        async with AsyncClient(transport=ASGITransport(app=app),base_url='http://test') as client:
            capability=(await client.get('/v1/quant-workflows/capabilities')).json()
            assert not capability['end_to_end_qualified'] and not capability['live_supported']
            payload={'instrument_id':'EQUITY:CN.SSE:600519'}
            response=await client.post('/v1/quant-workflows',json=payload,headers={'Idempotency-Key':'workflow-http'})
            assert response.status_code==202
            run_id=response.json()['run']['run_id']
            assert (await client.post('/v1/quant-workflows',json={**payload,'allow_order_intent':True},headers={'Idempotency-Key':'forged-http'})).status_code==422
            assert (await client.post(f'/v1/quant-workflows/{run_id}/advance',json={'disposition':'ADVANCE'})).status_code==409
            assert (await client.post(f'/v1/quant-workflows/{run_id}/pause')).json()['run']['state']=='PAUSED'
            assert (await client.post(f'/v1/quant-workflows/{run_id}/cancel')).json()['run']['state']=='CANCELLED'
            assert (await client.get(f'/v1/quant-workflows/{run_id}')).status_code==200
    finally:await repo.close()


async def test_projection_notification_resumes_observation_and_preserves_pause(dispatch_environment):
    from platforms.workflow_hub.application.dependencies import DependencyNotifications
    from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
    from platforms.shared.kernel.ids import new_uuid7
    repo=WorkflowRepository(dispatch_environment)
    async def observe(context):return StageResult(disposition='OBSERVE',reason='CONTROLLED_OBSERVATION')
    handler=WorkflowWorker(repo,{Stage.DATA_CHECK:observe})
    try:
        run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519'),'observation-wake')
        step=(await repo.steps(run['run_id']))[0]
        worker,_=await kafka_delivery(dispatch_environment,'workflow',step['dispatch_id'],handler.execute)
        await worker.repository.close()
        assert (await repo.get_run(run['run_id']))['state']=='OBSERVING'
        pool=await repo.pool();projection=new_uuid7()
        # Controlled READY manifest tests notification control only, not projection.
        await pool.execute("insert into core.analytics_projections(projection_id,tenant_id,kind,aggregate_id,source_identity,source_ref,state) values($1::uuid,$2::uuid,'controlled-ready','wake',$3,'{}','READY')",projection,LOCAL_TENANT_ID,'a'*64)
        async with pool.acquire() as c,c.transaction():
            identifier=await repo.enqueue_in(c,'workflow-wake',run['run_id'],'controlled-observation-wake',{'run_id':run['run_id'],'generation':0,'stage':'DATA_CHECK','projection_id':projection})
        worker,record=await kafka_delivery(dispatch_environment,'workflow-wake',identifier,DependencyNotifications(repo).execute)
        try:await worker.process(record)
        finally:await worker.repository.close()
        awake=await repo.get_run(run['run_id'])
        assert awake['state']=='QUEUED' and awake['stage_attempts']==1
        await repo.control(run['run_id'],'pause')
        assert (await repo.control(run['run_id'],'resume',expected_wait=(0,'DATA_CHECK')))['state']=='PAUSED'
    finally:await repo.close()
