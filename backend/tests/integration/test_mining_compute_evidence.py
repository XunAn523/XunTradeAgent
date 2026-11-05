import json
from pathlib import Path
from uuid import uuid4

import pytest

from platforms.factor_hub.adapters.mining_artifacts import MiningArtifacts
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository,MiningConflict,LeaseLost
from platforms.factor_hub.domain.mining_contracts import MiningRequest
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore


@pytest.mark.integration
async def test_artifact_round_trip_requires_scope_and_physical_integrity(fresh_database_url,tmp_path):
    artifacts=MiningArtifacts(fresh_database_url,FilesystemArtifactStore(tmp_path/"objects"))
    run_id=str(uuid4())
    try:
        saved=await artifacts.put(run_id,"a"*64,"prepared",{"bars":[{"close":"10"}]})
        assert await artifacts.get(saved.artifact_id,run_id=run_id,request_hash="a"*64,role="prepared",expected_hash=saved.sha256)=={"bars":[{"close":"10"}]}
        assert (await artifacts.put(run_id,"a"*64,"prepared",{"bars":[{"close":"10"}]})).artifact_id==saved.artifact_id
        with pytest.raises(ValueError,match="scope or role"):
            await artifacts.get(saved.artifact_id,run_id=str(uuid4()),request_hash="a"*64)
        with pytest.raises(ValueError,match="scope or role"):
            await artifacts.get(saved.artifact_id,run_id=run_id,request_hash="a"*64,role="frozen")
        with pytest.raises(ValueError,match="checkpoint hash"):
            await artifacts.get(saved.artifact_id,run_id=run_id,request_hash="a"*64,expected_hash="b"*64)
        from urllib.parse import urlparse
        from urllib.request import url2pathname
        Path(url2pathname(urlparse(saved.uri).path)).write_text("corrupted object")
        from platforms.shared.kernel.errors import AgentSnapshotHashMismatchError
        with pytest.raises(AgentSnapshotHashMismatchError):
            await artifacts.get(saved.artifact_id,run_id=run_id,request_hash="a"*64)
    finally:
        await artifacts.close()


@pytest.mark.integration
async def test_started_trials_survive_worker_loss_and_consume_shared_budget(fresh_database_url,tmp_path):
    import asyncpg
    repository=PostgresMiningRepository(fresh_database_url)
    artifacts=MiningArtifacts(fresh_database_url,FilesystemArtifactStore(tmp_path/"objects"))
    run=await repository.create(MiningRequest(snapshot_id=uuid4(),research_series_id="compute-recovery",budget={"max_attempts":2}),"compute-recovery")
    connection=await asyncpg.connect(fresh_database_url)
    try:
        first=await repository.lease("first")
        token=str(first["lease_token"])
        saved=await artifacts.put(run["run_id"],run["request_hash"],"prepared",{})
        await repository.checkpoint(run["run_id"],token,stage="SEARCHING",artifact_id=saved.artifact_id,artifact_hash=saved.sha256)
        started={"type":"START","trial":{"sequence":1,"kind":"MOMENTUM","parameters":{"window":2}}}
        await repository.trial_progress(run["run_id"],token,started)
        await repository.trial_progress(run["run_id"],token,started)
        assert (await repository.get(run["run_id"]))["trial_count"]==1
        await repository.usage(run["run_id"],token,maximum_rss_bytes=200000000,elapsed_ms=150)
        await connection.execute("update factor.mining_runs set lease_until=now()-interval '1 second' where run_id=$1::uuid",run["run_id"])
        second=await repository.lease("second")
        assert second["trial_count"]==1 and second["compute_started_at"] is not None
        assert await connection.fetchval("select status from factor.mining_trials where run_id=$1::uuid and sequence=1",run["run_id"])=="INTERRUPTED"
        with pytest.raises(LeaseLost):
            await repository.trial_progress(run["run_id"],token,started)
        token=str(second["lease_token"])
        with pytest.raises(MiningConflict,match="another attempt"):
            await repository.trial_progress(run["run_id"],token,started)
        started["trial"]["sequence"]=2
        await repository.trial_progress(run["run_id"],token,started)
        done={"type":"DONE","trial":{**started["trial"],"status":"INVALID","reason":"CONTROLLED_FAILURE"}}
        await repository.trial_progress(run["run_id"],token,done)
        await repository.trial_progress(run["run_id"],token,done)
        with pytest.raises(MiningConflict,match="change its saved result"):
            await repository.trial_progress(run["run_id"],token,{"type":"DONE","trial":{**done["trial"],"reason":"changed"}})
        started["trial"]["sequence"]=3
        with pytest.raises(MiningConflict,match="remaining budget"):
            await repository.trial_progress(run["run_id"],token,started)
        assert (await repository.get(run["run_id"]))["trial_count"]==2
        usage=await connection.fetchrow("select maximum_rss_bytes,elapsed_ms from factor.mining_run_attempts where run_id=$1::uuid and attempt=1",run["run_id"])
        assert dict(usage)=={"maximum_rss_bytes":200000000,"elapsed_ms":150}
    finally:
        await connection.close()
        await repository.close()
        await artifacts.close()
