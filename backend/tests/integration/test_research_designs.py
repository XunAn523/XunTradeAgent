from datetime import datetime,timezone
from dataclasses import replace
from decimal import Decimal
import json
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest

from platforms.factor_hub.application.research_design import ResearchDesigns
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository,MiningConflict
from platforms.factor_hub.domain.mining_contracts import SearchConfiguration,MiningRequest
from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.integration.test_mining_worker import worker
from tests.integration.test_factor_combination_mining import combination_components


async def base_snapshot(fixture):
    fixture.snapshots._query_bars.execute.return_value=SimpleNamespace(bars=tuple(fixture.bars[:200]))
    return await fixture.snapshots.create(SnapshotRequest('parquet_replay',fixture.bars[0].instrument_id,
        CanonicalTimeframe.D1,min_bars=200,max_bars=200),idempotency_key='design-frozen-prefix')


CONFIG=SearchConfiguration(templates=({'kind':'MOMENTUM','parameters':{'window':[2]}},),
    budget={'max_attempts':1,'max_seconds':30}).canonical()


@pytest.mark.integration
async def test_current_design_cannot_relabel_old_holdout_and_is_frozen_in_real_pg(fresh_database_url,f1_fixture):
    repository=PostgresMiningRepository(fresh_database_url);service=ResearchDesigns(repository,f1_fixture.snapshots)
    try:
        base=await base_snapshot(f1_fixture)
        design=await service.register(base['snapshot_id'],CONFIG,'new-real-design-v1')
        assert await service.register(base['snapshot_id'],CONFIG,'new-real-design-v1')==design
        with pytest.raises(MiningConflict):await service.register(base['snapshot_id'],{**CONFIG,'seed':17},'new-real-design-v1')
        result=await service.submit(design['design_id'],f1_fixture.snapshot['snapshot_id'])
        assert result['state']=='WAITING_FOR_UNSEEN_HOLDOUT' and 'HOLDOUT_NOT_AFTER_REGISTRATION' in result['reason_codes']
        pool=await repository.pool()
        assert await pool.fetchval('select count(*) from factor.mining_runs')==0
        with pytest.raises(MiningConflict,match='reference library changed'):
            await repository.create(MiningRequest(**CONFIG,snapshot_id=f1_fixture.snapshot['snapshot_id'],research_series_id='frozen-library-race'),
                'frozen-library-race',expected_references=[{'unregistered':'changed reference'}])
        assert await pool.fetchval('select count(*) from factor.mining_runs')==0
        changed=(replace(f1_fixture.bars[0],close=f1_fixture.bars[0].close+Decimal('.01')),*f1_fixture.bars[1:])
        f1_fixture.snapshots._query_bars.execute.return_value=SimpleNamespace(bars=changed)
        rewritten=await f1_fixture.snapshots.create(SnapshotRequest('parquet_replay',changed[0].instrument_id,CanonicalTimeframe.D1,min_bars=300,max_bars=300),idempotency_key='rewritten-prefix-fixture')
        with pytest.raises(MiningConflict,match='Frozen input prefix changed'):await service.submit(design['design_id'],rewritten['snapshot_id'])
        with pytest.raises(asyncpg.RaiseError):await pool.execute("update factor.research_designs set registered_at='2024-01-01'")
        with pytest.raises(asyncpg.RaiseError):await pool.execute('delete from factor.research_designs')
        with pytest.raises(ValueError):await service.register(base['snapshot_id'],{**CONFIG,'budget':{'max_attempts':65}},'outside-design-budget')
    finally:await repository.close()


@pytest.mark.integration
async def test_controlled_historical_design_crash_resumes_one_real_kafka_run_and_rejects_overlap(dispatch_environment,f1_fixture,tmp_path,monkeypatch):
    instance,repository,artifacts=worker(dispatch_environment,f1_fixture,tmp_path)
    service=ResearchDesigns(repository,f1_fixture.snapshots)
    try:
        base=await base_snapshot(f1_fixture);registered=await service.register(base['snapshot_id'],CONFIG,'current-control-registration')
        pool=await repository.pool();identity=str(uuid4())
        # A separately inserted, explicitly historical laboratory fixture. The
        # production registrar always uses PG clock_timestamp, with no override.
        async def historical(identifier,key):
            await pool.execute('''insert into factor.research_designs(design_id,tenant_id,idempotency_key,plan_hash,plan,base_snapshot_id,registered_at)
                select $1::uuid,tenant_id,$2,plan_hash,plan,base_snapshot_id,'2025-01-01T00:00:00Z' from factor.research_designs where design_id=$3::uuid''',
                identifier,key,registered['design_id'])
        await historical(identity,'controlled-before-data-fixture')
        original=repository.create
        async def crash_after_commit(*args,**kwargs):
            await original(*args,**kwargs)
            raise RuntimeError('controlled crash after mining commit before design link')
        monkeypatch.setattr(repository,'create',crash_after_commit)
        with pytest.raises(RuntimeError):await service.submit(identity,f1_fixture.snapshot['snapshot_id'])
        assert (await service.status(identity))['state']=='ADMITTED'
        dispatch=await pool.fetchrow("select * from core.dispatch_tasks where kind='mining'")
        async def execute(grant):
            await instance.run_once(grant['aggregate_id'])
            return (await repository.get(grant['aggregate_id']))['state']=='SUCCEEDED'
        consumer,record=await kafka_delivery(dispatch_environment,'mining',str(dispatch['dispatch_id']),execute)
        try:await consumer.process(record)
        finally:await consumer.repository.close()
        monkeypatch.setattr(repository,'create',original)
        complete=await service.submit(identity,f1_fixture.snapshot['snapshot_id'])
        assert complete['state']=='SUBMITTED' and complete['automatic_publication'] is False
        assert await service.submit(identity,f1_fixture.snapshot['snapshot_id'])==complete
        assert (await repository.get(complete['run_id']))['state']=='SUCCEEDED'
        assert await pool.fetchval('select count(*) from factor.mining_runs')==1
        assert await pool.fetchval("select count(*) from core.dispatch_tasks where kind='mining'")==1
        assert await pool.fetchval('select count(*) from factor.factor_publications')==0
        other=str(uuid4());await historical(other,'overlapping-control-fixture')
        with pytest.raises(MiningConflict,match='exposed or reserved'):await service.submit(other,f1_fixture.snapshot['snapshot_id'])
    finally:await artifacts.close();await repository.close()


@pytest.mark.integration
async def test_combination_design_freezes_real_fixed_component_proofs_before_new_holdout(combination_components,f1_fixture):
    instance,repository,artifacts,library,publications,studies=combination_components
    service=ResearchDesigns(repository,f1_fixture.snapshots)
    config=SearchConfiguration(engine_id='factor_combination_v1',
        combination={'factors':[{'factor_id':item.factor_id,'revision':item.revision} for item in publications],
            'weight_grid':[[.5,.5],[.75,.25],[.25,.75]]},budget={'max_attempts':3,'max_seconds':60}).canonical()
    design=await service.register(f1_fixture.snapshot['snapshot_id'],config,'f3-fixed-before-new-holdout')
    pool=await repository.pool()
    plan=json.loads(await pool.fetchval('select plan::text from factor.research_designs where design_id=$1::uuid',design['design_id']))
    assert len(plan['references'])==2 and all(item['definition'] for item in plan['references'])
    assert (await service.submit(design['design_id'],f1_fixture.snapshot['snapshot_id']))['state']=='WAITING_FOR_UNSEEN_HOLDOUT'
    assert await pool.fetchval('select count(*) from factor.mining_runs')==2  # Historical component fixtures only.
