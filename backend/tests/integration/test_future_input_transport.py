"""Controlled declaration/selection dates test future transport, never elapsed proof."""
import asyncio
from datetime import datetime,timezone,timedelta
import json
import os

import pytest

from apps.market_gateway.collection_handler import MarketCollectionHandler
from apps.operations_service.kafka_observation import observe_kafka
from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
from platforms.data_hub.adapters.repositories.postgres.range_delivery_repository import RangeDeliveryRepository
from platforms.data_hub.application.range_delivery import RangeDeliveryService
from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import WorkflowRequest,Stage
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.integration.test_data_range_transport import require_flink
from tests.integration.test_runtime_successor_research import TwoPerRole
from tests.flink_pipeline_support import source_has_checkpointed_records
from tests.workflow_support import technical_pipeline,pump_until
from scripts.synthetic_paper_feed import closed_bars


@pytest.mark.parametrize('current_window',[False,True],ids=['controlled-past-transport','actual-missing-window'])
async def test_controlled_future_range_waits_for_ch_preserves_prefix_and_seeds_new_paper_input(dispatch_environment,tmp_path,monkeypatch,current_window):
    flink=require_flink() if not current_window else None
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'));monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    instrument='EQUITY:CN.SSE:600036'
    async with technical_pipeline(dispatch_environment,tmp_path,TwoPerRole(),instrument_id=instrument) as f:
        await pump_until(f,'PAPER_RUNNING');pool=await f.repo.pool();parent=f.run
        bundles=await f.research.bundles(parent['run_id'],0)
        bundle=next(item for item in bundles if len(item['body']['combination']['descriptor']['roles']['STOP_LOSS'])==2)
        roles=await f.results.get(parent['run_id'],0,'ROLE_EVALUATION',include_series=True)
        used={item['candidate_hash'] for item in bundle['body']['candidates']}
        proposals=[{key:item[key] for key in ('role','name','hypothesis','formula')} for item in roles['metadata']['candidates'] if item['candidate_hash'] in used]
        available=closed_bars(datetime.now(timezone.utc),instrument_id=instrument)
        known=available[-300:] if current_window else available[:300]
        snapshot=await f.snapshots.create(SnapshotRequest('parquet_replay',instrument,CanonicalTimeframe.D1,min_bars=300,max_bars=300),
            idempotency_key='controlled-known-prefix-before-future',frozen_history=HistoryRead(known,
                {row.open_time.isoformat():row.revision for row in known},{'AVAILABLE':300},'CONTROLLED_FUTURE_TRANSPORT_PRECONDITION'))
        declared=datetime.now(timezone.utc) if current_window else known[-1].close_time+timedelta(seconds=1)
        child=await f.repo.create(WorkflowRequest(instrument_id=instrument,mode='synthetic_paper',snapshot_id=snapshot['snapshot_id']),'controlled-future-input-child')
        body={'version':'workflow-runtime-successor-v1','evidence':'CONTROLLED_UPSTREAM_PREREQUISITE_NOT_RUNTIME_ACCEPTANCE',
            'action':'COMBINATION','target_role':'STOP_LOSS','source_proposals':proposals,'parent_combination':bundle['body']['combination'],
            'parent_role_result_hash':roles['result_hash'],'parent_model_call_id':roles['metadata']['model_call_id'],
            'known_snapshot_id':snapshot['snapshot_id'],'known_snapshot_hash':snapshot['snapshot_hash'],
            'mapping_policy':'REFIT_ON_NEW_CHILD_TRAIN_ONLY_PARENT_RUNNING_MAPPINGS_UNCHANGED','feedback':{},
            'clock_evidence':'CONTROLLED_HISTORICAL_FIXTURE'}
        await pool.execute('''insert into workflow.runtime_successors(parent_run_id,child_run_id,contrast_result_id,body,body_hash,created_at)
            values($1::uuid,$2::uuid,$3::uuid,$4::jsonb,$5,$6)''',parent['run_id'],child['run_id'],roles['result_id'],json.dumps(body),canonical_hash(body),declared)
        from platforms.workflow_hub.application.campaign_budget import CampaignBudget
        await CampaignBudget(f.repo).link_acceptance(parent['run_id'],child['run_id'],'USER_CONTROLLED_PIPELINE_BUDGET')
        f.stage_handlers.update({Stage.DATA_CHECK:DataDeliveryService(f.repo,f.snapshots).execute,Stage.RESEARCH_DESIGN:StudyDesignService(f.repo,f.snapshots).execute})
        f.handlers['workflow']=WorkflowWorker(f.repo,f.stage_handlers).execute
        f.run=child
        await pump_until(f,'ATTRIBUTION')
        research=await f.results.get(child['run_id'],0,'BUNDLE_BACKTEST',include_series=True)
        selected=research['metadata']['selected_bundle_hash']
        assert selected is not None,'The declared synthetic fixture must qualify without changing gates'
        chosen=next(item for item in await f.research.bundles(child['run_id'],0) if item['bundle_hash']==selected)
        # Isolate the future-input component using a clearly controlled upstream
        # selection timestamp. No production clock or runtime receipt is changed.
        rationale={'policy':'CONTROLLED_FUTURE_SELECTION_PRECONDITION','real_alpha_qualified':False}
        async with pool.acquire() as c,c.transaction():
            await c.execute('''insert into workflow.strategy_selections(run_id,bundle_id,research_result_id,rationale,rationale_hash,created_at)
                values($1::uuid,$2::uuid,$3::uuid,$4::jsonb,$5,$6)''',child['run_id'],chosen['bundle_id'],research['result_id'],json.dumps(rationale),canonical_hash(rationale),declared+timedelta(seconds=1))
            await f.repo._new_step(c,child['run_id'],0,Stage.INDEPENDENT_VALIDATION,dispatch=True)
            await c.execute("update workflow.runs set state='QUEUED' where run_id=$1::uuid",child['run_id'])
        if current_window:
            from tests.workflow_support import restrict_future_calendar
            await restrict_future_calendar(pool, instrument)
            from tests.integration.test_kafka_dispatch import kafka_delivery
            from platforms.workflow_hub.application.future_holdout import release_reviewed_future_designs
            async def run_current():
                active=await f.repo.get_run(child['run_id'])
                step=next(row for row in await f.repo.steps(child['run_id']) if row['step_id']==active['current_step_id'])
                worker,_=await kafka_delivery(dispatch_environment,'workflow',step['dispatch_id'],f.handlers['workflow'])
                await worker.repository.close()
            await run_current()
            assert (await f.repo.get_run(child['run_id']))['reason']=='FUTURE_REVIEWED_CALENDAR_REQUIRED'
            assert await pool.fetchval("select count(*) from workflow.backtest_admissions where run_id=$1::uuid and kind='INDEPENDENT'",child['run_id'])==0
            assert await pool.fetchval('select count(*) from workflow.future_inputs')==0
            await f.repo.control(child['run_id'],'pause')
            assert await release_reviewed_future_designs(f.repo)==0
            assert (await f.repo.get_run(child['run_id']))['state']=='PAUSED'
            with pytest.raises(ValueError,match='further candidate'):
                await StudyDesignService(f.repo,f.snapshots).model_input(child['run_id'])
            await f.repo.control(child['run_id'],'resume')
            await pool.execute("update market.data_profiles set allow_research=false where provider_id='parquet_replay'")
            await run_current()
            assert (await f.repo.get_run(child['run_id']))['reason']=='FUTURE_DATA_USE_DENIED'
            assert await pool.fetchval("select count(*) from workflow.backtest_admissions where run_id=$1::uuid and kind='INDEPENDENT'",child['run_id'])==0
            return
        reader=ClickHouseMarketFactStore(os.environ['CLICKHOUSE_URL'],os.environ['CLICKHOUSE_USER'],os.environ['CLICKHOUSE_PASSWORD'])
        class Delay:
            visible=False
            async def read_closed_bars(self,**query):
                return await reader.read_closed_bars(**query) if self.visible else HistoryRead((),{}, {},'CONTROLLED_VISIBILITY_DELAY')
        delayed=Delay();ranges=RangeDeliveryRepository(dispatch_environment)
        delivery=RangeDeliveryService(ranges,f.snapshots,delayed)
        f.handlers['market-background']=MarketCollectionHandler(None,delivery,workflow_enabled=True).execute
        publisher=KafkaOutboxPublisher(PublisherSettings(dispatch_environment,os.environ['KAFKA_BOOTSTRAP_SERVERS']))
        await publisher.start()
        async def expose_after_checkpoint():
            async with asyncio.timeout(120):
                while True:
                    await publisher.publish_once()
                    raw=await pool.fetchrow("select count(*) as total,count(*) filter(where publish_status<>'PUBLISHED') as pending from core.outbox_events where event_type='market.raw.normalized.v1'")
                    if raw['total']>=59 and raw['pending']==0:
                        streams=await observe_kafka(os.environ['KAFKA_BOOTSTRAP_SERVERS'],[('flink-normalizer',flink['group_id'],'market.raw.normalized.v1')])
                        if source_has_checkpointed_records(streams[0]):delayed.visible=True;return
                    await asyncio.sleep(.05)
        observer=asyncio.create_task(expose_after_checkpoint())
        try:
            await pump_until(f,'PAPER_RUNNING',seconds=150)
            await observer
            future=await f.independent.future.get(child['run_id'])
            assert future['manifest']['row_count']==359 and future['manifest']['clock_evidence']=='CONTROLLED_HISTORICAL_FIXTURE'
            assert future['snapshot_id']!=snapshot['snapshot_id']
            from platforms.data_hub.domain.data_use import DataUse
            _,combined=await f.snapshots.read_rows(future['snapshot_id'],DataUse.BACKTEST)
            _,original=await f.snapshots.read_rows(snapshot['snapshot_id'],DataUse.FACTOR)
            assert canonical_hash(combined[:300])==canonical_hash(original) and len(combined)==359
            binding=await f.admission.get(child['run_id'])
            assert binding['seed_snapshot_id']==future['snapshot_id']
            assert binding['body']['clock_evidence']=='CONTROLLED_HISTORICAL_FIXTURE'
            assert await pool.fetchval('select count(*) from workflow.paper_sessions')==0
            assert await pool.fetchval('select count(*) from trading.orders')==0
            with pytest.raises(Exception,match='retained'):
                await pool.execute('delete from workflow.future_inputs where run_id=$1::uuid',child['run_id'])
        finally:
            observer.cancel()
            await asyncio.gather(observer,return_exceptions=True)
            await publisher.close();await delivery.close();await ranges.close();await reader.close()
