from copy import deepcopy
import pytest

from platforms.data_hub.domain.data_use import DataUse
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import Stage, WorkflowRequest
from tests.integration.test_quant_workflow_repository import grant
from tests.integration.test_kafka_dispatch import dispatch_environment, kafka_delivery


async def test_fixed_snapshot_becomes_verified_data_delivery(f1_fixture):
    repo=WorkflowRepository(f1_fixture.snapshots._database_url)
    try:
        run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',snapshot_id=f1_fixture.snapshot['snapshot_id']),'data-fixed-input')
        service=DataDeliveryService(repo,f1_fixture.snapshots)
        current=await grant(repo,run['run_id'])
        await WorkflowWorker(repo,{Stage.DATA_CHECK:service.execute}).execute(current)
        saved=await service.get(run['run_id'])
        assert saved['state']=='READY' and saved['delivery']['bar_count']==300
        assert saved['delivery']['data_origin']=='REPLAY_UNCLASSIFIED'
        assert saved['delivery']['known_at_evidence']=='SNAPSHOT_OBSERVED_NOT_HISTORICAL_PIT'
        assert (await repo.get_run(run['run_id']))['stage']=='RESEARCH_DESIGN'
    finally:await repo.close()


async def test_quality_report_missing_blocks_delivery(f1_fixture,monkeypatch):
    repo=WorkflowRepository(f1_fixture.snapshots._database_url)
    try:
        async def broken(*args,**kwargs):raise ValueError('quality report missing')
        monkeypatch.setattr(f1_fixture.snapshots,'read_quality_report',broken)
        run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',snapshot_id=f1_fixture.snapshot['snapshot_id']),'missing-quality')
        service=DataDeliveryService(repo,f1_fixture.snapshots)
        await WorkflowWorker(repo,{Stage.DATA_CHECK:service.execute}).execute(await grant(repo,run['run_id']))
        assert (await service.get(run['run_id']))['state']=='WAITING'
        assert (await repo.get_run(run['run_id']))['stage']=='DATA_CHECK'
    finally:await repo.close()


async def test_real_kafka_stage_reads_authorized_frozen_rows(dispatch_environment,f1_fixture):
    repo=WorkflowRepository(dispatch_environment)
    try:
        service=DataDeliveryService(repo,f1_fixture.snapshots)
        run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',snapshot_id=f1_fixture.snapshot['snapshot_id']),'kafka-data-gate')
        step=(await repo.steps(run['run_id']))[0]
        handler=WorkflowWorker(repo,{Stage.DATA_CHECK:service.execute})
        worker,record=await kafka_delivery(dispatch_environment,'workflow',step['dispatch_id'],handler.execute)
        try:
            await worker.process(record)
            assert (await service.get(run['run_id']))['state']=='READY'
            assert (await repo.get_run(run['run_id']))['stage_attempts']==1
        finally:await worker.repository.close()
    finally:await repo.close()


async def test_source_wait_reuses_one_durable_collection_plan(dispatch_environment,f1_fixture):
    from platforms.data_hub.application.market_data_collector import MarketDataCollector
    repo=WorkflowRepository(dispatch_environment)
    collector=MarketDataCollector(None,None,None,None)
    service=DataDeliveryService(repo,f1_fixture.snapshots,collector)
    try:
        prior_calls=f1_fixture.snapshots._query_bars.execute.await_count
        request=WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',data_requirement={
            'provider_id':'eastmoney_public','min_bars':300,'max_bars':300})
        run=await repo.create(request,'stable-data-plan')
        worker=WorkflowWorker(repo,{Stage.DATA_CHECK:service.execute})
        await worker.execute(await grant(repo,run['run_id']))
        before=await service.get(run['run_id'])
        assert before['state']=='WAITING' and before['collection_dispatch_id']
        await repo.control(run['run_id'],'resume')
        await worker.execute(await grant(repo,run['run_id']))
        after=await service.get(run['run_id'])
        assert after['collection_dispatch_id']==before['collection_dispatch_id']
        assert await (await repo.pool()).fetchval("select count(*) from core.dispatch_tasks where kind='market-background'")==1
        assert f1_fixture.snapshots._query_bars.execute.await_count==prior_calls
    finally:
        await collector.close();await repo.close()


async def test_missing_input_and_unproven_synthetic_stay_waiting(f1_fixture):
    repo=WorkflowRepository(f1_fixture.snapshots._database_url)
    service=DataDeliveryService(repo,f1_fixture.snapshots)
    try:
        for key,changes,reason in [('absent',{},'DATA_INPUT_REQUIRED'),('not-owned',{'snapshot_id':f1_fixture.snapshot['snapshot_id'],'mode':'synthetic_paper'},'DATA_VALIDATION_OR_PROJECTION_REQUIRED')]:
            run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',**changes),'data-'+key)
            await WorkflowWorker(repo,{Stage.DATA_CHECK:service.execute}).execute(await grant(repo,run['run_id']))
            assert (await repo.get_run(run['run_id']))['state']=='WAITING'
            assert (await service.get(run['run_id']))['reason']==reason
    finally:await repo.close()


async def test_gap_and_future_rows_fail_even_if_marked_available(f1_fixture):
    repo=WorkflowRepository(f1_fixture.snapshots._database_url)
    service=DataDeliveryService(repo,f1_fixture.snapshots)
    try:
        snapshot,rows=await f1_fixture.snapshots.read_rows(f1_fixture.snapshot['snapshot_id'],DataUse.FACTOR)
        context={'request':WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519')}
        incomplete=deepcopy(snapshot)
        incomplete['bar_count']-=1
        incomplete['members'][0]['bar_count']-=1
        with pytest.raises(ValueError,match='CALENDAR'):
            await service._check(context,incomplete,rows[:100]+rows[101:])
        forged=deepcopy(rows)
        forged[-1]['close_time']='2099-01-01T00:00:00+00:00'
        with pytest.raises(ValueError,match='CALENDAR'):
            await service._check(context,snapshot,forged)
        invalid=deepcopy(rows);invalid[-1]['volume']=None
        with pytest.raises(ValueError,match='OHLCV'):
            await service._check(context,snapshot,invalid)
        from platforms.workflow_hub.domain.contracts import DataRequirement
        context['request']=WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',data_requirement=DataRequirement(
            provider_id='parquet_replay',min_bars=200,max_bars=1000,start_at=rows[0]['open_time']))
        with pytest.raises(ValueError,match='CALENDAR'):
            await service._check(context,incomplete,rows[1:])
    finally:await repo.close()


async def test_owned_synthetic_provenance_is_accepted_without_real_market_claims(fresh_database_url,tmp_path):
    import asyncpg
    from scripts.synthetic_paper_feed import initialize,closed_bars
    from platforms.data_hub.application.snapshot_service import DatasetSnapshotService,SnapshotRequest
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    from platforms.data_hub.ports.history_reader import HistoryRead
    from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
    connection=await asyncpg.connect(fresh_database_url)
    try:
        await initialize(connection)
        now=await connection.fetchval('select clock_timestamp()')
        bars=closed_bars(now)[-300:]
    finally:await connection.close()
    snapshots=DatasetSnapshotService(database_url=fresh_database_url,artifact_store=FilesystemArtifactStore(tmp_path/'synthetic-input'),query_bars=None,history_reader=None)
    repo=WorkflowRepository(fresh_database_url)
    try:
        history=HistoryRead(bars,{bar.open_time.isoformat():bar.revision for bar in bars},{'AVAILABLE':len(bars)},'CONTROLLED_OWNED_SYNTHETIC_FIXTURE')
        snapshot=await snapshots.create(SnapshotRequest('parquet_replay','EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,min_bars=300,max_bars=300),idempotency_key='owned-synthetic-input',frozen_history=history)
        run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',snapshot_id=snapshot['snapshot_id'],mode='synthetic_paper'),'owned-synthetic-workflow')
        service=DataDeliveryService(repo,snapshots)
        await WorkflowWorker(repo,{Stage.DATA_CHECK:service.execute}).execute(await grant(repo,run['run_id']))
        assert (await service.get(run['run_id']))['delivery']['data_origin']=='OWNED_SYNTHETIC'
        assert (await repo.get_run(run['run_id']))['stage']=='RESEARCH_DESIGN'
        from platforms.workflow_hub.application.study import StudyDesignService
        study=StudyDesignService(repo,snapshots)
        await WorkflowWorker(repo,{Stage.RESEARCH_DESIGN:study.execute}).execute(await grant(repo,run['run_id']))
        assert (await repo.get_run(run['run_id']))['stage']=='FACTOR_SEARCH'
        design,model_rows=await study.model_input(run['run_id'])
        assert len(model_rows)==design['plan']['segments']['train']['stop']
        assert model_rows[-1]['close_time']<bars[design['plan']['segments']['selection']['start']].close_time.isoformat()
        _,research_rows=await study.research_input(run['run_id'])
        assert len(research_rows)<design['plan']['segments']['holdout']['start']
        with pytest.raises(Exception,match='immutable'):
            await (await repo.pool()).execute("update workflow.study_designs set plan='{}' where run_id=$1::uuid",run['run_id'])
        await (await repo.pool()).execute("update workflow.study_designs set holdout_bundle_hash=$2,holdout_started_at=clock_timestamp() where run_id=$1::uuid",run['run_id'],'1'*64)
        with pytest.raises(ValueError,match='grant'):
            await study.model_input(run['run_id'])
        with pytest.raises(Exception,match='immutable'):
            await (await repo.pool()).execute("update workflow.study_designs set holdout_bundle_hash=$2 where run_id=$1::uuid",run['run_id'],'2'*64)
    finally:
        await snapshots.close();await repo.close()
