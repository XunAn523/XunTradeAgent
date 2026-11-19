"""Controlled range metadata lifecycle; never elapsed Paper date evidence."""
from datetime import timedelta
from unittest.mock import AsyncMock
import pytest

from apps.market_gateway.collection_handler import MarketCollectionHandler
from platforms.data_hub.adapters.repositories.postgres.range_delivery_repository import RangeDeliveryRepository
from platforms.data_hub.domain.range_delivery import RangeRequest
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import WorkflowRequest,Stage,StageResult
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery


async def test_declared_windows_release_only_due_unpaused_consumers_through_kafka(dispatch_environment):
    ranges=RangeDeliveryRepository(dispatch_environment);workflow=WorkflowRepository(dispatch_environment)
    pool=await ranges.pool();jobs={}
    now=await pool.fetchval('select clock_timestamp()')
    async def stage(context):
        job=await ranges.request(RangeRequest('parquet_replay','EQUITY:CN.SSE:600519',12,12),'window:'+context['run_id'],context)
        jobs[context['run_id']]=job['delivery_id']
        return StageResult(disposition='WAIT',reason='CONTROLLED_WINDOW_METADATA_WAIT')
    handler=WorkflowWorker(workflow,{Stage.DATA_CHECK:stage})
    async def deliver(kind,identifier,callback):
        worker,_=await kafka_delivery(dispatch_environment,kind,identifier,callback)
        await worker.repository.close()
    async def park(current):
        # Two explicit metadata fixtures: due and future. No clock is advanced.
        offset=-1 if current['payload']['delivery_id']==jobs[due['run_id']] else 86400
        await ranges.status(current,'WAITING_WINDOW','CONTROLLED_DECLARED_WINDOW',plan={
            'version':'CONTROLLED_WINDOW_RELEASE_METADATA','last_required_close':(now+timedelta(seconds=offset)).isoformat()})
        return True
    try:
        due=await workflow.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519'),'window-due')
        future=await workflow.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519'),'window-future')
        for run in (due,future):
            await deliver('workflow',(await workflow.steps(run['run_id']))[0]['dispatch_id'],handler.execute)
            job=await ranges.get(jobs[run['run_id']])
            await deliver('market-background',job['dispatch_id'],park)
        await workflow.control(due['run_id'],'pause')
        assert await ranges.release_windows()==[]
        assert (await ranges.get(jobs[due['run_id']]))['state']=='WAITING_WINDOW'
        await workflow.control(due['run_id'],'resume')
        before=await ranges.get(jobs[due['run_id']])
        assert await ranges.release_windows()==[before['delivery_id']]
        after=await ranges.get(before['delivery_id'])
        assert after['state']=='REQUESTED' and after['dispatch_id']!=before['dispatch_id']
        assert after['generation']==before['generation'] and after['plan_hash']==before['plan_hash']
        assert await ranges.release_windows()==[]
        calls=[]
        async def collect(current):calls.append(current['payload']);return True
        await deliver('market-background',after['dispatch_id'],collect)
        assert calls==[{'kind':'workflow-range','delivery_id':after['delivery_id'],'generation':0}]
        assert (await ranges.get(jobs[future['run_id']]))['state']=='WAITING_WINDOW'
        assert await pool.fetchval('select count(*) from market.ingestion_batches')==0
    finally:await ranges.close();await workflow.close()


async def test_disabled_workflow_range_never_falls_through_to_public_collector():
    from types import SimpleNamespace
    collector=SimpleNamespace(perform_payload=AsyncMock())
    ranges=SimpleNamespace(execute=AsyncMock(),repository=SimpleNamespace(status=AsyncMock()))
    handler=MarketCollectionHandler(collector,ranges,workflow_enabled=False)
    grant={'payload':{'kind':'workflow-range'}}
    assert await handler.execute(grant)
    ranges.repository.status.assert_awaited_once_with(grant,'WAITING_METADATA','WORKFLOW_A_DISABLED')
    collector.perform_payload.assert_not_awaited();ranges.execute.assert_not_awaited()
