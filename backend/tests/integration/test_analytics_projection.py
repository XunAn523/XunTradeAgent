import asyncio
from datetime import datetime,timezone
import json
from uuid import uuid4

import pytest

from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from platforms.shared.adapters.analytics import AnalyticsStore,AnalyticsUnavailable
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository

pytestmark=pytest.mark.integration


async def deliver(store,kind,aggregate,body):
    identifier=await store.observe(kind,aggregate,body)
    dispatch=await (await store.repository.pool()).fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",identifier)
    failures=[]
    async def handle(grant):
        try:return await store.project(grant)
        except Exception:
            import traceback
            failures.append(traceback.format_exc())
            raise
    worker,record=await kafka_delivery(store.repository.database_url,'projection',str(dispatch),handle)
    await worker.repository.close()
    assert not failures,failures
    row=await (await store.repository.pool()).fetchrow('select * from core.analytics_projections where projection_id=$1::uuid',identifier)
    assert row['state']=='READY',dict(row)
    return identifier,record


async def test_market_observations_project_and_duplicate_ack_is_idempotent(dispatch_environment,tmp_path,monkeypatch):
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'))
    store=AnalyticsStore(dispatch_environment)
    now=datetime.now(timezone.utc).isoformat()
    instrument='EQUITY:CN.SSE:600519'
    quote={'instrument_id':instrument,'provider_id':'controlled-synthetic','last':'101.12345678','observed_at':now}
    book={'instrument_id':instrument,'provider_id':'controlled-synthetic','observed_at':now,
        'bids':[{'price':'101.00','quantity':None}],'asks':[{'price':'102.00','quantity':'100'}]}
    tape={'instrument_id':instrument,'provider_id':'controlled-synthetic','trades':[
        {'sequence':1,'observed_at':now,'price':'101.12345678','quantity':'100','side':'BUY'}]}
    from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    bars=[bar.to_dict() for bar in AnalysisInputGateway._builtin_replay_bars(instrument,CanonicalTimeframe.D1,12)]
    try:
        projection,record=await deliver(store,'quotes','synthetic-quote',{'quotes':[quote]})
        assert await store.observe('quotes','synthetic-quote',{'quotes':[quote]})==projection
        assert (await store.read_series(projection))['quotes']==[quote]
        await deliver(store,'book','synthetic-book',book)
        await deliver(store,'tape','synthetic-tape',tape)
        await deliver(store,'bars','synthetic-bars',{'bars':bars})
        client=await store.facts._get_client()
        from uuid import UUID,uuid5
        identifier=str(uuid5(UUID(projection),'quotes:0'))
        result=await asyncio.to_thread(client.query,'select countDistinct(event_id) from market_data.quote_ticks_v1 where event_id={event:UUID}',parameters={'event':identifier})
        assert result.result_rows[0][0]==1
        # Simulate CH insert succeeding before the PG acknowledgement, then re-execute the same immutable projection.
        await (await store.repository.pool()).execute("update core.analytics_projections set state='PENDING' where projection_id=$1::uuid",projection)
        await (await store.repository.pool()).execute("update core.dispatch_tasks set state='WAITING',eligible_at=clock_timestamp()-interval '1 second' where aggregate_id=$1",projection)
        grant=await store.repository.claim(json.loads(record.value)['payload']['dispatch_id'],'projection','restarted-projection')
        assert await store.project(grant)
        assert (await store.read_series(projection))['quotes']==[quote]
        await store.repository.finish(str(grant['dispatch_id']),str(grant['lease_token']),completed=True)
        monkeypatch.setenv('CLICKHOUSE_URL','http://127.0.0.1:1')
        bad=AnalyticsStore(dispatch_environment)
        try:
            with pytest.raises(AnalyticsUnavailable):await bad.read_series(projection)
        finally:await bad.close()
    finally:await store.close()


async def test_formal_factor_values_and_backtest_report_survive_series_migration(dispatch_environment,f1_fixture,tmp_path,monkeypatch):
    from tests.integration.test_kafka_dispatch import test_mining_and_backtest_consume_only_the_notified_task
    from platforms.trading_hub.adapters.backtest_repository import BacktestRepository
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(f1_fixture.root))
    await test_mining_and_backtest_consume_only_the_notified_task(dispatch_environment,f1_fixture,tmp_path)
    store=AnalyticsStore(dispatch_environment)
    repository=BacktestRepository(dispatch_environment)
    try:
        pool=await store.repository.pool()
        manifests=await pool.fetch("select projection_id,kind,aggregate_id from core.analytics_projections where kind in ('mining','backtest') order by kind")
        assert {row['kind'] for row in manifests}=={'mining','backtest'}
        original={row['aggregate_id']:(await repository.get(row['aggregate_id']))['report'] for row in manifests if row['kind']=='backtest'}
        for row in manifests:
            projection=str(row['projection_id'])
            dispatch=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",projection)
            errors=[]
            async def handler(grant):
                try:return await store.project(grant)
                except Exception:
                    import traceback
                    errors.append(traceback.format_exc())
                    raise
            consumer,_=await kafka_delivery(dispatch_environment,'projection',str(dispatch),handler)
            await consumer.repository.close()
            assert not errors,errors
            assert await pool.fetchval('select state from core.analytics_projections where projection_id=$1',row['projection_id'])=='READY'
            series=await store.read_series(projection)
            if row['kind']=='backtest':
                migrated=(await repository.get(row['aggregate_id']))['report']
                assert migrated==original[row['aggregate_id']]
                raw=await pool.fetchval('select result_json from trading.versioned_backtest_runs where run_id=$1::uuid',row['aggregate_id'])
                assert 'equity_curve' not in json.loads(raw)
                assert len(series['equity_curve'])>0
            else:
                vectors={name:values for name,values in series.items() if name.startswith('factor:')}
                assert vectors and all(len(values)==300 for values in vectors.values())
                assert any(not point['valid'] for points in vectors.values() for point in points)
        from platforms.shared.adapters.analytics_migration import enqueue_history,restore_reports
        before=await pool.fetchval('select count(*) from core.analytics_projections')
        counts=await enqueue_history(store,page_size=1)
        assert counts['backtest']==1 and counts['mining']==1
        assert await pool.fetchval('select count(*) from core.analytics_projections')==before
        assert await restore_reports(store)==1
        for identifier,report in original.items():
            assert (await repository.get(identifier))['report']==report
            raw=await pool.fetchval('select result_json from trading.versioned_backtest_runs where run_id=$1::uuid',identifier)
            assert json.loads(raw)==report
    finally:await store.close();await repository.close()


async def test_signals_orders_history_and_paginated_series(dispatch_environment,f1_fixture,tmp_path,monkeypatch):
    from apps.api.tests.test_user_strategy_authoring_api import _source
    from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
    from platforms.strategy_hub.application.runtime_service import UserStrategyRuntimeService
    from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
    from platforms.shared.adapters.analytics_migration import enqueue_history,enqueue_bar_history
    from tests.paper_ledger_support import versioned_order
    import asyncpg
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(f1_fixture.root))
    store=AnalyticsStore(dispatch_environment)
    authoring=PostgresUserStrategyAuthoringService(dispatch_environment)
    snapshots=DatasetSnapshotService(database_url=dispatch_environment,artifact_store=store.files,query_bars=None,history_reader=None)
    service=UserStrategyRuntimeService(database_url=dispatch_environment,authoring=authoring,snapshots=snapshots)
    connection=await asyncpg.connect(dispatch_environment)
    try:
        snapshot=f1_fixture.snapshot
        source=_source().replace('EQUITY:SSE:600519',f1_fixture.bars[0].instrument_id).replace('development-profile',snapshot['provenance']['data_use']['data_profile_id'])
        strategy=(await authoring.create('Synthetic projection acceptance'))['strategy_id']
        await authoring.save_draft(strategy,source);await authoring.validate(strategy);await authoring.publish(strategy)
        signal=await service.evaluate(strategy,1,snapshot_id=snapshot['snapshot_id'],as_of=f1_fixture.bars[-1].close_time,
            position={'context_id':'projection','version':'v1','quantity':0,'cash':100000},idempotency_key='fixed-signal')
        order=await versioned_order(dispatch_environment,connection,f1_fixture.bars[0])
        before=await connection.fetchval('select count(*) from core.analytics_projections')
        from platforms.shared.adapters.analytics import canonical
        from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
        artifact=await store.files.put_immutable(canonical({'equity_curve':[100,101],'positions':[0,.2],'trades':[],'engine_id':'historical-zero-cost'}).encode(),
            tenant_id=LOCAL_TENANT_ID,artifact_id=str(uuid4()),kind='backtest.report',content_type='application/json',retention_class='research-audit')
        artifact=await store.artifacts.register(artifact)
        await connection.execute("insert into core.artifact_links(tenant_id,aggregate_type,aggregate_id,role,artifact_id) values($1::uuid,'backtest_run',$2,'result',$3::uuid)",LOCAL_TENANT_ID,str(uuid4()),artifact.artifact_id)
        counts=await enqueue_history(store,page_size=1)
        assert counts['user-signal']==1 and counts['order-events']>=1
        assert counts['legacy-archives']==1
        await enqueue_history(store,page_size=1)
        assert await connection.fetchval('select count(*) from core.analytics_projections')==before+1
        manifests=await connection.fetch('select projection_id,kind from core.analytics_projections')
        for manifest in manifests:
            identifier=str(manifest['projection_id'])
            task=await connection.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",identifier)
            worker,_=await kafka_delivery(dispatch_environment,'projection',str(task),store.project)
            await worker.repository.close()
            assert await connection.fetchval('select state from core.analytics_projections where projection_id=$1',manifest['projection_id'])=='READY'
            series='report' if manifest['kind']=='legacy' else manifest['kind']
            points=await store.read_points(identifier,series,0,1)
            assert len(points)==1
            assert await store.read_points(identifier,series,1,1)==[]
        from apps.api.src.routers.analytics import projections,points as api_points
        from types import SimpleNamespace
        operations=SimpleNamespace(stack=SimpleNamespace(unified=True),research=SimpleNamespace(database_url=dispatch_environment))
        page=await projections(0,1,operations)
        assert page['total']==before+1 and isinstance(page['items'][0]['series_counts'],dict)
        entry=page['items'][0];name=next(iter(entry['series_counts']))
        assert (await api_points(entry['projection_id'],name,0,1,operations))['storage']=='CLICKHOUSE'
        # Real, bounded history reads preserve microsecond page boundaries and original facts.
        from platforms.data_hub.domain.instrument import AssetClass
        await store.facts.append_bar_revisions(asset_class=AssetClass.EQUITY,bars=f1_fixture.bars[:5])
        history=await enqueue_bar_history(store,page_size=2)
        assert history['logical_closed_bars']>=5 and history['pages']>=3
        assert await connection.fetchval('select count(*) from trading.orders')==1
        assert await connection.fetchval('select count(*) from trading.fills')==0
    finally:
        await connection.close();await service.close();await authoring.close();await snapshots.close();await store.close()


async def test_agent_input_series_keeps_archive_and_avoids_new_pg_bar_copy(dispatch_environment,tmp_path,monkeypatch):
    from apps.market_gateway.bootstrap import build_services
    from apps.agent_service.bootstrap import build_agent_services
    from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputRequest
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    from platforms.shared.adapters.analytics_migration import enqueue_history
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'));monkeypatch.setenv('AGENT_AUDIT_DIR',str(tmp_path/'audit'))
    market=build_services();agent=build_agent_services(market);store=AnalyticsStore(dispatch_environment)
    try:
        snapshot=await agent.inputs.resolve(AnalysisInputRequest('parquet_replay','EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,60))
        await agent.runs.register_snapshot(snapshot)
        pool=await store.repository.pool()
        assert await pool.fetchval('select count(*) from public.agent_snapshot_artifacts')==0
        assert (await agent.runs.snapshot(snapshot.snapshot_id)).snapshot_hash==snapshot.snapshot_hash
        projection=await pool.fetchval("select projection_id from core.analytics_projections where kind='agent-input'")
        task=await pool.fetchval('select dispatch_id from core.dispatch_tasks where aggregate_id=$1',str(projection))
        worker,_=await kafka_delivery(dispatch_environment,'projection',str(task),store.project)
        await worker.repository.close()
        assert (await store.read_series(str(projection)))['bars']==[bar.to_dict() for bar in snapshot.closed_bars]
        await enqueue_history(store,page_size=1)
        assert await pool.fetchval("select count(*) from core.analytics_projections where kind='agent-input'")==1
    finally:await store.close();await agent.close();await market.close()


async def test_long_monthly_history_respects_default_clickhouse_partition_limit(dispatch_environment,tmp_path,monkeypatch):
    from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'))
    bars=[bar.to_dict() for bar in AnalysisInputGateway._builtin_replay_bars('EQUITY:CN.SSE:600519',CanonicalTimeframe.MONTH1,240)]
    assert len({bar['close_time'][:7] for bar in bars})>100
    store=AnalyticsStore(dispatch_environment)
    try:
        identifier,_=await deliver(store,'bars','synthetic-20-year-monthly',{'bars':bars})
        assert (await store.read_series(identifier))['bars']==bars
        client=await store.facts._get_client()
        from uuid import UUID,uuid5
        events=[str(uuid5(UUID(identifier),'quality:'+str(index))) for index in range(len(bars))]
        rows=await asyncio.to_thread(client.query,'select count() from market_data.market_quality_facts_logical_v1 where event_id in {events:Array(UUID)}',parameters={'events':events})
        assert rows.result_rows[0][0]==240
    finally:await store.close()
