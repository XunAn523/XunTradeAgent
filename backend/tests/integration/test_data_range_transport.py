"""Owned real PG/Kafka/Flink/CH range transport, synthetic prices, no paid model."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import subprocess

import pytest

from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
from apps.market_gateway.collection_handler import MarketCollectionHandler
from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
from platforms.data_hub.adapters.repositories.postgres.range_delivery_repository import RangeDeliveryRepository
from platforms.data_hub.application.range_delivery import RangeDeliveryService
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.range_delivery import RangeRequest
from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.application.dependencies import DependencyNotifications
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.contracts import WorkflowRequest,Stage,StageResult
from scripts.synthetic_paper_feed import initialize
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.integration.test_quant_workflow_repository import grant
from tests.stack_runtime import owned_stack
from tests.flink_pipeline_support import source_has_checkpointed_records
from apps.operations_service.kafka_observation import observe_kafka


def require_flink():
    root=Path(__file__).resolve().parents[2]
    path=Path(os.getenv('XUNTRADE_TEST_WORKFLOW_FLINK_MANIFEST',str(root/'var/validation/workflow-a-20261119/flink/manifest.json'))).resolve()
    assert path.is_relative_to((root/'var/validation').resolve())
    if not path.exists():pytest.skip('Requires the separately owned Workflow A Flink lab')
    lab=owned_stack();data=json.loads(path.read_text(encoding='utf-8'))
    from scripts.runtime_isolation import deny_validation_resources
    deny_validation_resources(data)
    assert data['parent_token']==lab['token'] and data['network']==lab['network']
    for role,identifier in data['services'].items():
        row=json.loads(subprocess.check_output(['docker','inspect',identifier],text=True))[0]
        assert row['Config']['Labels']['xuntrade.workflow-a-flink']==data['token'] and row['State']['Running']
    assert hashlib.sha256((root/'jobs/flink/normalize-bars/target/normalize-bars.jar').read_bytes()).hexdigest()==data['jar_sha256']
    import httpx
    with httpx.Client(trust_env=False,timeout=5) as client:
        response=client.get('http://127.0.0.1:'+str(data['port'])+'/jobs/'+data['job_id'])
        assert response.status_code==200 and response.json()['state']=='RUNNING','Owned Flink fixture job must be RUNNING before transport acceptance'
    return data


@pytest.mark.parametrize('full_workflow',[False,True],ids=['component-12','workflow-300'])
async def test_actual_range_delivery_waits_for_flink_then_wakes_and_reuses_snapshot(dispatch_environment,tmp_path,full_workflow):
    flink=require_flink();database=dispatch_environment
    repo=RangeDeliveryRepository(database);workflow=WorkflowRepository(database);pool=await repo.pool()
    async with pool.acquire() as c:
        async with c.transaction():
            profile=await resolve_profile(c,'parquet_replay','EQUITY')
            await c.execute("update market.data_profiles set effective_from='2025-01-01T00:00:00+00:00' where data_profile_id=$1::uuid",profile['data_profile_id'])
        await initialize(c)
    reader=ClickHouseMarketFactStore(os.environ['CLICKHOUSE_URL'],os.environ['CLICKHOUSE_USER'],os.environ['CLICKHOUSE_PASSWORD'])
    class VisibilityDelay:
        """Controlled visibility delay; underlying Kafka/Flink/CH remains real."""
        visible=False
        async def read_closed_bars(self,**query):
            return await reader.read_closed_bars(**query) if self.visible else HistoryRead((),{}, {},'CONTROLLED_VISIBILITY_DELAY')
    delayed=VisibilityDelay()
    snapshots=DatasetSnapshotService(database_url=database,artifact_store=FilesystemArtifactStore(tmp_path/'snapshots'),query_bars=None,history_reader=reader)
    service=RangeDeliveryService(repo,snapshots,delayed);jobs={}
    request=RangeRequest('parquet_replay','EQUITY:CN.SSE:600036' if full_workflow else 'EQUITY:CN.SSE:600519',
        300 if full_workflow else 12,300 if full_workflow else 12)
    delivery=DataDeliveryService(workflow,snapshots,ranges=repo)
    collection=MarketCollectionHandler(None,service,workflow_enabled=True)
    intent=WorkflowRequest(instrument_id=request.instrument_id,mode='synthetic_paper',data_requirement={
        'provider_id':'parquet_replay','min_bars':300,'max_bars':300}) if full_workflow else WorkflowRequest(instrument_id=request.instrument_id)
    async def stage(context):
        if full_workflow:
            result=await delivery.execute(context)
            jobs[context['run_id']]=(await delivery.get(context['run_id']))['range_delivery_id']
            return result
        job=await repo.request(request,'range:'+context['run_id'],context);jobs[context['run_id']]=job['delivery_id']
        if job['state']=='READY' and job['projection_state']=='READY':
            return StageResult(disposition='ADVANCE',reason='CONTROLLED_RANGE_CONSUMER_VERIFIED',references={'snapshot_id':job['snapshot_id']})
        return StageResult(disposition='WAIT',reason='CONTROLLED_RANGE_CONSUMER_WAIT')
    handler=WorkflowWorker(workflow,{Stage.DATA_CHECK:stage,Stage.RESEARCH_DESIGN:StudyDesignService(workflow,snapshots).execute})
    publisher=KafkaOutboxPublisher(PublisherSettings(database,os.environ['KAFKA_BOOTSTRAP_SERVERS']))
    await publisher.start()
    async def deliver(kind,identifier,callback):
        errors=[]
        async def checked(current):
            try:return await callback(current)
            except Exception as error:
                import traceback
                errors.append((type(error).__name__,str(error),traceback.format_exc()));raise
        worker,record=await kafka_delivery(database,kind,str(identifier),checked)
        try:assert not errors,errors
        finally:await worker.repository.close()
    try:
        run=await workflow.create(intent,'range-consumer-one')
        await deliver('workflow',(await workflow.steps(run['run_id']))[0]['dispatch_id'],handler.execute)
        job=await repo.get(jobs[run['run_id']]);assert job['state']=='REQUESTED'
        await deliver('market-background',job['dispatch_id'],collection.execute)
        waiting=await repo.get(job['delivery_id'])
        assert waiting['state']=='WAITING_CH' and waiting['snapshot_id'] is None
        assert await pool.fetchval('select count(*) from market.ingestion_watermarks')>0
        async with asyncio.timeout(45):
            while (await repo.get(job['delivery_id']))['state']!='READY':
                await publisher.publish_once()
                current=await repo.get(job['delivery_id']);task=await repo.get_capture(job['delivery_id'],0)
                assert current['state'] not in {'WAITING_METADATA','FAILED'},{'state':current['state'],'reason':current['reason']}
                if task:
                    # Only actual normalized CH facts can finish this step.
                    pending=await pool.fetchval("select count(*) from core.outbox_events where event_type='market.raw.normalized.v1' and publish_status<>'PUBLISHED'")
                    if pending==0 and not delayed.visible:
                        streams=await observe_kafka(os.environ['KAFKA_BOOTSTRAP_SERVERS'],[('flink-normalizer',flink['group_id'],'market.raw.normalized.v1')])
                        delayed.visible=source_has_checkpointed_records(streams[0])
                    if delayed.visible:
                        state=await pool.fetchrow('select state,eligible_at from core.dispatch_tasks where dispatch_id=$1::uuid',current['dispatch_id'])
                        if state['state']=='WAITING' and await pool.fetchval('select clock_timestamp()>=$1',state['eligible_at']):
                            await repo.recover_due();await deliver('market-background',current['dispatch_id'],collection.execute)
                await asyncio.sleep(.01)
        ready=await repo.get(job['delivery_id'])
        assert ready['manifest']['source_origin']=='PG_OUTBOX_SOURCE_BATCH'
        assert ready['manifest']['range']['bar_count']==request.min_bars and ready['manifest']['range']['read_authority']=='VERIFIED_CLICKHOUSE_RANGE'
        assert not ready['manifest']['live_qualified'] and ready['manifest']['data_origin']=='OWNED_SYNTHETIC'
        assert (await workflow.get_run(run['run_id']))['state']=='WAITING'
        projection=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",ready['projection_id'])
        await deliver('projection',projection,service.analytics.project)
        assert (await service.analytics.read_series(ready['projection_id']))['deliveries']==[ready['manifest']]
        wake=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='workflow-wake' and payload->>'projection_id'=$1",ready['projection_id'])
        if not full_workflow:await workflow.control(run['run_id'],'pause')
        await deliver('workflow-wake',wake,DependencyNotifications(workflow).execute)
        if not full_workflow:
            assert (await workflow.get_run(run['run_id']))['state']=='PAUSED'
            assert (await workflow.get(wake))['state']=='SUCCEEDED'
            await workflow.control(run['run_id'],'resume')
        current=await workflow.get_run(run['run_id'])
        step=next(row for row in await workflow.steps(run['run_id']) if row['step_id']==current['current_step_id'])
        await deliver('workflow',step['dispatch_id'],handler.execute)
        assert (await workflow.get_run(run['run_id']))['stage']=='RESEARCH_DESIGN'
        if full_workflow:
            accepted=await delivery.get(run['run_id'])
            assert accepted['delivery']['data_input_kind']=='D0_RANGE_DELIVERY'
            assert accepted['delivery']['range_manifest_hash']==ready['manifest_hash']
            current=await workflow.get_run(run['run_id'])
            study_step=next(row for row in await workflow.steps(run['run_id']) if row['step_id']==current['current_step_id'])
            await deliver('workflow',study_step['dispatch_id'],handler.execute)
            assert (await workflow.get_run(run['run_id']))['stage']=='FACTOR_SEARCH'
            design,model_rows=await StudyDesignService(workflow,snapshots).model_input(run['run_id'])
            assert len(model_rows)==design['plan']['segments']['train']['stop']
            assert len(model_rows)<design['plan']['segments']['holdout']['start']
        batches=await pool.fetchval('select count(*) from market.ingestion_batches')
        other=await workflow.create(intent,'range-consumer-two')
        await deliver('workflow',(await workflow.steps(other['run_id']))[0]['dispatch_id'],handler.execute)
        next_job=await repo.get(jobs[other['run_id']]);await deliver('market-background',next_job['dispatch_id'],collection.execute)
        reused=await repo.get(next_job['delivery_id'])
        assert reused['state']=='READY' and reused['snapshot_id']==ready['snapshot_id']
        assert reused['manifest']['source_origin']=='REUSED_VERIFIED_CH_RANGE'
        assert await pool.fetchval('select count(*) from market.ingestion_batches')==batches
        with pytest.raises(Exception,match='retained'):await pool.execute('delete from market.range_deliveries where delivery_id=$1::uuid',ready['delivery_id'])
        assert await pool.fetchval('select count(*) from trading.orders')==0
    finally:
        await publisher.close();await service.close();await reader.close();await snapshots.close();await repo.close();await workflow.close()
