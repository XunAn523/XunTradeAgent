import asyncio
import json
from pathlib import Path
import subprocess
import sys
import time

import psutil
import pytest

from platforms.factor_hub.adapters.phase_capabilities import compute_environment
from platforms.factor_hub.adapters.postgres_mining_repository import LeaseLost
from tests.contract.test_mining_process import _alive
from tests.integration.test_mining_worker import config,worker
from tests.integration.test_factor_library import mined


@pytest.mark.integration
@pytest.mark.parametrize('mode',['BEFORE_ADMISSION','AFTER_ADMISSION','AFTER_COMPUTE'])
async def test_hard_crash_preserves_authoritative_trial_budget(fresh_database_url,f1_fixture,tmp_path,mode):
    import asyncpg
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    connection=await asyncpg.connect(fresh_database_url)
    run=await repository.create(config(f1_fixture.snapshot,budget={'max_attempts':2}),mode)
    root=tmp_path/'hard-crash'
    root.mkdir()
    options=root/'options.json'
    options.write_text(json.dumps({'directory':str(root),'objects':str(f1_fixture.root),'mode':mode}),encoding='utf-8')
    environment=compute_environment()
    environment['XUNTRADE_CRASH_TEST_DATABASE_URL']=fresh_database_url
    members=[]
    with (root/'owner.log').open('wb') as log:
        owner=subprocess.Popen([sys.executable,'-m','tests.mining_crash_owner',str(options)],
            cwd=Path(__file__).resolve().parents[2],env=environment,stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT)
        owned=psutil.Process(owner.pid)
        try:
            deadline=time.monotonic()+15
            while not (root/'stopped').exists() and owner.poll() is None and time.monotonic()<deadline:
                await asyncio.sleep(.02)
            assert (root/'stopped').exists(),(root/'owner.log').read_text()
            members=owned.children(recursive=True)
            old=await connection.fetchrow('select lease_token,trial_count from factor.mining_runs where run_id=$1::uuid',run['run_id'])
            consumed=0 if mode=='BEFORE_ADMISSION' else 1
            assert old['trial_count']==consumed
            # START blocks before calculation until the PG commit is acknowledged.
            await asyncio.sleep(.2)
            journal=next((root/'processes').rglob('progress.ndjson'))
            rows=[json.loads(line) for line in journal.read_text().splitlines()]
            assert sum(item['type']=='DONE' for item in rows)==(1 if mode=='AFTER_COMPUTE' else 0)
            (root/'exit-now').write_text('hard exit')
            assert await asyncio.to_thread(owner.wait,timeout=5)==91
            deadline=time.monotonic()+5
            while any(_alive(member) for member in members) and time.monotonic()<deadline:
                await asyncio.sleep(.02)
            assert not any(_alive(member) for member in members)
            assert (await repository.get(run['run_id']))['trial_count']==consumed
            await connection.execute("update factor.mining_runs set lease_until=now()-interval '1 second' where run_id=$1::uuid",run['run_id'])
            assert await instance.run_once()
            resumed=await repository.get(run['run_id'])
            assert resumed['state']==('SUCCEEDED' if consumed==0 else 'BUDGET_EXHAUSTED'),resumed
            assert resumed['trial_count']==2
            if consumed:
                assert await connection.fetchval('select status from factor.mining_trials where run_id=$1::uuid and sequence=1',run['run_id'])=='INTERRUPTED'
                assert not await connection.fetchval('select exists(select 1 from factor.factor_revisions)')
            with pytest.raises(LeaseLost):
                await repository.trial_progress(run['run_id'],str(old['lease_token']),rows[0])
        finally:
            for member in reversed([owned,*members]):
                if _alive(member):
                    member.kill()
            await asyncio.to_thread(owner.wait,timeout=5)
            await connection.close()
            await repository.close()
            await artifacts.close()


@pytest.mark.integration
async def test_pre_policy_checkpoint_is_readable_but_not_silently_resumed(fresh_database_url,f1_fixture,tmp_path,monkeypatch):
    from tests.integration.test_mining_worker import SimulatedCrash
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    original=repository.checkpoint
    async def stopped(*args,**kwargs):
        await original(*args,**kwargs)
        if kwargs['stage']=='SEARCHING':
            raise SimulatedCrash()
    monkeypatch.setattr(repository,'checkpoint',stopped)
    try:
        run=await repository.create(config(f1_fixture.snapshot),'pre-policy-checkpoint')
        with pytest.raises(SimulatedCrash):
            await instance.run_once()
        pool=await repository.pool()
        await pool.execute("update factor.mining_runs set summary_json=summary_json-'runtime_policy',lease_until=now()-interval '1 second' where run_id=$1::uuid",run['run_id'])
        monkeypatch.setattr(repository,'checkpoint',original)
        assert (await repository.get(run['run_id']))['stage']=='SEARCHING'
        await instance.run_once()
        result=await repository.get(run['run_id'])
        assert result['state']=='FAILED' and result['error']['reason']=='UNVERIFIED_PRIOR_ADMISSION_POLICY'
        assert not await pool.fetchval('select exists(select 1 from factor.factor_revisions)')
    finally:
        await repository.close()
        await artifacts.close()


@pytest.mark.integration
async def test_pre_policy_report_cannot_be_newly_published_but_history_stays_readable(fresh_database_url,mined):
    from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
    library,_,_,run,request=mined
    receipt=await library.publish(request,'original-publication')
    pool=await library.repository.pool()
    await pool.execute("update factor.mining_runs set summary_json=summary_json-'runtime_policy' where run_id=$1::uuid",run['run_id'])
    detail=await library.inspect(str(request.factor_id),request.revision)
    assert detail['publication_state']=='PUBLISHED' and not detail['can_publish']
    with pytest.raises(MiningConflict,match='durable trial admission'):
        await library.publish(request,'new-publication-pre-policy')
    assert await library.publish(request,'original-publication')==receipt
    assert detail['report_metrics']['passed'] and detail['report_hash']
