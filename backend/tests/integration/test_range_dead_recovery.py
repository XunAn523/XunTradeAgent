"""Terminal source recovery is fenced, finite and always Kafka-dispatched."""
import asyncio

from platforms.data_hub.adapters.repositories.postgres.range_delivery_repository import RangeDeliveryRepository
from platforms.data_hub.domain.range_delivery import RangeRequest
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import Stage,StageResult,WorkflowRequest
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery


async def test_dead_range_reopens_only_on_new_parent_lease_preserving_old_captures(dispatch_environment):
    ranges=RangeDeliveryRepository(dispatch_environment);workflow=WorkflowRepository(dispatch_environment)
    ready=asyncio.Event();failed=asyncio.Event();first=True;job=None
    async def stage(context):
        nonlocal first,job
        job=await ranges.request(RangeRequest('parquet_replay','EQUITY:CN.SSE:600519',12,12),'controlled-dead-source',context)
        if first:
            first=False;ready.set();await asyncio.wait_for(failed.wait(),15)
        # Even if source failure finishes before its parent, the same parent
        # dispatch cannot reopen it and consume another generation.
        same=await ranges.request(RangeRequest('parquet_replay','EQUITY:CN.SSE:600519',12,12),'controlled-dead-source',context)
        assert same['generation']==job['generation'] and same['dispatch_id']==job['dispatch_id']
        return StageResult(disposition='WAIT',reason='CONTROLLED_SOURCE_RECOVERY_WAIT')
    handler=WorkflowWorker(workflow,{Stage.DATA_CHECK:stage})
    async def deliver(kind,identifier,callback):
        worker,record=await kafka_delivery(dispatch_environment,kind,identifier,callback)
        try:await worker.process(record)
        finally:await worker.repository.close()
    async def terminal(current):
        await ranges.capture(current,None,{'version':'CONTROLLED_TERMINAL_SOURCE_CAPTURE','generation':current['payload']['generation']})
        raise ValueError('Controlled terminal contract failure after capture')
    pending=None
    try:
        run=await workflow.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519'),'controlled-range-dead-parent')
        pending=asyncio.create_task(deliver('workflow',(await workflow.steps(run['run_id']))[0]['dispatch_id'],handler.execute))
        await asyncio.wait_for(ready.wait(),15)
        await deliver('market-background',job['dispatch_id'],terminal)
        failed.set();await pending
        original=await ranges.get(job['delivery_id'])
        assert original['state']=='WAITING_CH' and (await workflow.get(original['dispatch_id']))['state']=='DEAD'
        for generation in range(1,4):
            await workflow.control(run['run_id'],'resume')
            active=await workflow.get_run(run['run_id'])
            step=next(row for row in await workflow.steps(run['run_id']) if row['step_id']==active['current_step_id'])
            await deliver('workflow',step['dispatch_id'],handler.execute)
            current=await ranges.get(original['delivery_id'])
            assert current['generation']==generation and current['dispatch_id']!=original['dispatch_id']
            await deliver('market-background',current['dispatch_id'],terminal)
        await workflow.control(run['run_id'],'resume')
        active=await workflow.get_run(run['run_id']);step=next(row for row in await workflow.steps(run['run_id']) if row['step_id']==active['current_step_id'])
        await deliver('workflow',step['dispatch_id'],handler.execute)
        assert (await ranges.get(original['delivery_id']))['generation']==3
        assert (await ranges.get(original['delivery_id']))['reason']=='RANGE_REOPEN_LIMIT_REACHED'
        pool=await ranges.pool()
        assert await pool.fetchval('select count(*) from market.range_captures')==4
        assert await pool.fetchval("select count(*) from core.dispatch_tasks where kind='market-background'")==4
        assert (await ranges.get_capture(original['delivery_id'],0))['body']['generation']==0
        assert await pool.fetchval('select count(*) from trading.orders')==0
    finally:
        if pending and not pending.done():pending.cancel()
        await ranges.close();await workflow.close()
