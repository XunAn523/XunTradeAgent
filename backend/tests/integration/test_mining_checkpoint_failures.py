"""Actual frozen checkpoint recovery rejects absent or incompatible evidence."""
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

import pytest

from tests.integration.test_mining_worker import SimulatedCrash,config,worker
from tests.integration.test_factor_library import mined


@pytest.mark.integration
@pytest.mark.parametrize('fault',['missing_object','corrupt_object','changed_request','changed_request_zero'])
async def test_frozen_checkpoint_failure_cannot_restart_or_register_factors(fresh_database_url,f1_fixture,tmp_path,monkeypatch,fault):
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    original=repository.checkpoint
    async def crash(*args,**kwargs):
        await original(*args,**kwargs)
        if kwargs['stage']=='FREEZING':
            raise SimulatedCrash()
    monkeypatch.setattr(repository,'checkpoint',crash)
    try:
        request=config(f1_fixture.snapshot,**({'validation':{'minimum_abs_validation_ic':1}} if fault=='changed_request_zero' else {}))
        run=await repository.create(request,'frozen-checkpoint-failure')
        with pytest.raises(SimulatedCrash):
            await instance.run_once()
        pool=await repository.pool()
        before=await pool.fetchrow('select checkpoint_artifact_id,trial_count,request_hash from factor.mining_runs where run_id=$1::uuid',run['run_id'])
        assert before['trial_count']==2
        if fault.startswith('changed_request'):
            await pool.execute("update factor.mining_runs set request_json=jsonb_set(request_json,'{seed}','1'::jsonb) where run_id=$1::uuid",run['run_id'])
        else:
            artifact=await artifacts._catalog.find(str(before['checkpoint_artifact_id']))
            path=Path(url2pathname(urlparse(artifact.uri).path)).resolve()
            assert path.is_relative_to(f1_fixture.root.resolve())
            if fault=='missing_object':
                path.unlink()
            else:
                path.write_bytes(path.read_bytes()+b'corrupt')
        await pool.execute("update factor.mining_runs set lease_until=now()-interval '1 second' where run_id=$1::uuid",run['run_id'])
        monkeypatch.setattr(repository,'checkpoint',original)
        assert await instance.run_once()
        after=await repository.get(run['run_id'])
        reason='REQUEST_HASH_MISMATCH' if fault.startswith('changed_request') else 'FROZEN_CHECKPOINT_UNAVAILABLE'
        assert after['state']=='FAILED' and after['error']['reason']==reason,after
        assert after['trial_count']==2 and after['request_hash']==before['request_hash']
        assert await pool.fetchval('select checkpoint_artifact_id from factor.mining_runs where run_id=$1::uuid',run['run_id'])==before['checkpoint_artifact_id']
        assert not await pool.fetchval('select exists(select 1 from factor.factor_revisions)')
        assert not await pool.fetchval('select exists(select 1 from factor.holdout_accesses)')
    finally:
        await repository.close()
        await artifacts.close()


@pytest.mark.integration
async def test_completed_request_corruption_prevents_new_publication(fresh_database_url,mined):
    from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
    library,_,_,run,request=mined
    pool=await library.repository.pool()
    await pool.execute("update factor.mining_runs set request_json=jsonb_set(request_json,'{seed}','1'::jsonb) where run_id=$1::uuid",run['run_id'])
    with pytest.raises(MiningConflict):
        await library.publish(request,'corrupted-complete-request')
    detail=await library.inspect(str(request.factor_id),request.revision)
    assert not detail['can_publish'] and detail['report_metrics']['passed']
    assert not await pool.fetchval('select exists(select 1 from factor.factor_publications)')
