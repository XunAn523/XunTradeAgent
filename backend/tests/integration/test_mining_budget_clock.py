"""Persistent budgets use the same authority clock as their timestamps."""
from datetime import datetime,timedelta
import asyncio

import pytest

from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository,LeaseLost
from platforms.factor_hub.domain.mining_contracts import MiningRequest
from tests.integration.test_mining_worker import config,worker,logs


def skewed_clock(seconds):
    class HostClock(datetime):
        @classmethod
        def now(cls,tz=None):
            return datetime.now(tz)+timedelta(seconds=seconds)
    return HostClock


@pytest.mark.integration
@pytest.mark.parametrize('offset',[-86400,86400])
async def test_mining_wall_budget_does_not_depend_on_worker_host_clock(fresh_database_url,f1_fixture,tmp_path,monkeypatch,offset):
    from platforms.factor_hub.application import mining_worker
    monkeypatch.setattr(mining_worker,'datetime',skewed_clock(offset))
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    try:
        run=await repository.create(config(f1_fixture.snapshot),'skewed-worker-clock')
        assert await instance.run_once()
        completed=await repository.get(run['run_id'])
        assert completed['state']=='SUCCEEDED',(completed,logs(tmp_path))
        assert completed['trial_count']==2
    finally:
        await repository.close()
        await artifacts.close()


@pytest.mark.integration
@pytest.mark.parametrize('operation',['usage','heartbeat'])
async def test_lease_cannot_write_after_expiring_while_waiting_for_row_lock(fresh_database_url,operation):
    import asyncpg
    repository=PostgresMiningRepository(fresh_database_url)
    blocker=await asyncpg.connect(fresh_database_url)
    task=None
    transaction=None
    try:
        request=MiningRequest(source={'provider_id':'eastmoney_public','instrument_id':'EQUITY:CN.SSE:600519'},research_series_id='lock-expiry')
        run=await repository.create(request,'lock-expiry')
        grant=await repository.lease('blocked-old-owner',lease_seconds=1)
        transaction=blocker.transaction()
        await transaction.start()
        await blocker.fetchrow('select run_id from factor.mining_runs where run_id=$1::uuid for update',run['run_id'])
        action=repository.usage(run['run_id'],str(grant['lease_token']),maximum_rss_bytes=123,elapsed_ms=456) if operation=='usage' else repository.heartbeat(run['run_id'],str(grant['lease_token']))
        task=asyncio.create_task(action)
        await asyncio.sleep(.1)
        assert not task.done()
        await asyncio.sleep(1.1)
        await transaction.commit()
        transaction=None
        if operation=='usage':
            with pytest.raises(LeaseLost):
                await task
        else:
            assert await task is None
        pool=await repository.pool()
        assert await pool.fetchval('select lease_until<=clock_timestamp() from factor.mining_runs where run_id=$1::uuid',run['run_id'])
        assert (await repository.get(run['run_id']))['resources']['maximum_rss_bytes']==0
    finally:
        if transaction is not None:
            await transaction.rollback()
        if task is not None and not task.done():
            task.cancel()
        await blocker.close()
        await repository.close()


@pytest.mark.integration
@pytest.mark.parametrize('offset',[-86400,86400])
async def test_data_wait_deadline_cannot_expire_early_or_extend_with_host_clock(fresh_database_url,monkeypatch,offset):
    from platforms.factor_hub.adapters import postgres_mining_repository
    monkeypatch.setattr(postgres_mining_repository,'datetime',skewed_clock(offset),raising=False)
    repository=PostgresMiningRepository(fresh_database_url)
    request=MiningRequest(source={'provider_id':'eastmoney_public','instrument_id':'EQUITY:CN.SSE:600519'},research_series_id='skewed-wait')
    try:
        run=await repository.create(request,'skewed-wait-clock')
        grant=await repository.lease('skewed-wait-worker')
        await repository.wait_for_data(run['run_id'],str(grant['lease_token']))
        assert (await repository.get(run['run_id']))['state']=='WAITING_FOR_DATA'
        pool=await repository.pool()
        await pool.execute("update factor.mining_runs set created_at=now()-interval '301 seconds',next_attempt_at=now()-interval '1 second' where run_id=$1::uuid",run['run_id'])
        grant=await repository.lease('skewed-wait-retry')
        await repository.wait_for_data(run['run_id'],str(grant['lease_token']))
        completed=await repository.get(run['run_id'])
        assert completed['state']=='FAILED' and completed['error']['reason']=='DATA_WAIT_TIMEOUT'
    finally:
        await repository.close()


@pytest.mark.integration
async def test_completed_zero_selection_cannot_succeed_after_authority_budget_expired(fresh_database_url,f1_fixture,tmp_path,monkeypatch):
    from platforms.factor_hub.application import mining_worker
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    original=mining_worker.execute_phase
    async def delayed_return(**kwargs):
        outcome,result=await original(**kwargs)
        if kwargs['role']=='search' and outcome.state=='SUCCEEDED':
            pool=await repository.pool()
            # Model time spent returning/decoding a completed phase, including
            # a zero-selection search which never needs a validator process.
            await pool.execute("update factor.mining_runs set compute_started_at=clock_timestamp()-interval '31 seconds' where run_id=$1::uuid",kwargs['run_id'])
        return outcome,result
    monkeypatch.setattr(mining_worker,'execute_phase',delayed_return)
    try:
        run=await repository.create(config(f1_fixture.snapshot,validation={'minimum_abs_validation_ic':1}),'late-zero-selection')
        await instance.run_once()
        completed=await repository.get(run['run_id'])
        assert completed['state']=='BUDGET_EXHAUSTED' and completed['error']['reason']=='WALL_TIME_LIMIT'
        assert completed['trial_count']==2 and completed['resources']['elapsed_ms']>0
        pool=await repository.pool()
        assert not await pool.fetchval('select exists(select 1 from factor.factor_revisions)')
    finally:
        await repository.close()
        await artifacts.close()
