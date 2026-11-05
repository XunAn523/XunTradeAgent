import asyncio
from datetime import datetime,timedelta,timezone
import json
from uuid import uuid4

import pytest

from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository,MiningConflict,LeaseLost,CancellationRequested
from platforms.factor_hub.domain.mining_contracts import MiningRequest
from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID


def request(**changes):
    return MiningRequest.model_validate({"snapshot_id":uuid4(),"research_series_id":"lifecycle-fixture",**changes})


async def artifact(database_url,path,run,stage):
    store=FilesystemArtifactStore(path)
    saved=await store.put_immutable(json.dumps({"run_id":run["run_id"],"stage":stage}).encode(),
        tenant_id=LOCAL_TENANT_ID,artifact_id=str(uuid4()),kind="factor_mining.checkpoint",content_type="application/json",retention_class="research-audit")
    repository=PostgresArtifactRepository(database_url)
    try:
        return await repository.register(saved,metadata={"run_id":run["run_id"],"request_hash":run["request_hash"]})
    finally:
        await repository.close()


async def freeze(repository,database_url,path,run,grant,selection_hash):
    checkpoint=await artifact(database_url,path,run,"FREEZING")
    await repository.checkpoint(run["run_id"],str(grant["lease_token"]),stage="FREEZING",
        artifact_id=checkpoint.artifact_id,artifact_hash=checkpoint.sha256,
        snapshot_id=run["request"]["snapshot_id"],summary={"selection_hash":selection_hash})


@pytest.mark.integration
async def test_stable_pending_request_conflict_paging_cancel_and_restart(fresh_database_url):
    repository=PostgresMiningRepository(fresh_database_url)
    try:
        config=request()
        runs=await asyncio.gather(*(repository.create(config,"stable-pending") for _ in range(4)))
        assert len({run["run_id"] for run in runs})==1
        run=runs[0]
        assert run["state"]=="PENDING" and run["snapshot_id"] is None
        assert "lease_token" not in run
        with pytest.raises(MiningConflict):
            await repository.create(request(),"stable-pending")
        assert (await repository.list(limit=1))["total"]==1
        assert "request" not in (await repository.list(limit=1))["items"][0]
        await repository.close()
        repository=PostgresMiningRepository(fresh_database_url)
        assert (await repository.get(run["run_id"]))["request_hash"]==config.request_hash()
        assert (await repository.cancel(run["run_id"]))["state"]=="CANCELLED"
        assert await repository.lease("worker-a") is None
        assert [row["type"] for row in await repository.events(run["run_id"])]==["CREATED","CANCEL_REQUESTED"]
    finally:
        await repository.close()


@pytest.mark.integration
async def test_expired_owned_lease_recovers_and_rejects_late_results(fresh_database_url):
    import asyncpg
    repository=PostgresMiningRepository(fresh_database_url)
    run=await repository.create(request(),"owned-lease")
    connection=await asyncpg.connect(fresh_database_url)
    try:
        first=await repository.lease("worker-old")
        assert first["attempt_count"]==1
        assert await repository.lease("worker-other") is None
        await connection.execute("update factor.mining_runs set lease_until=now()-interval '1 second' where run_id=$1::uuid",run["run_id"])
        assert await repository.heartbeat(run["run_id"],str(first["lease_token"])) is None
        second=await repository.lease("worker-new")
        assert second["attempt_count"]==2 and second["lease_token"]!=first["lease_token"]
        with pytest.raises(LeaseLost):
            await repository.terminal(run["run_id"],str(first["lease_token"]),"FAILED")
        await repository.cancel(run["run_id"])
        assert (await repository.heartbeat(run["run_id"],str(second["lease_token"])))["cancel_requested"]
        with pytest.raises(CancellationRequested):
            await repository.terminal(run["run_id"],str(second["lease_token"]),"FAILED")
        await repository.terminal(run["run_id"],str(second["lease_token"]),"CANCELLED")
        assert (await repository.get(run["run_id"]))["state"]=="CANCELLED"
        assert await connection.fetchval("select state from factor.mining_run_attempts where run_id=$1::uuid and attempt=1",run["run_id"])=="LOST"
    finally:
        await connection.close()
        await repository.close()


@pytest.mark.integration
async def test_cancelled_crashed_worker_and_checkpoint_artifact_guards(fresh_database_url,tmp_path):
    import asyncpg
    repository=PostgresMiningRepository(fresh_database_url)
    run=await repository.create(request(),"checkpoint-guard")
    connection=await asyncpg.connect(fresh_database_url)
    try:
        grant=await repository.lease("worker-a")
        token=str(grant["lease_token"])
        with pytest.raises(MiningConflict,match="artifact"):
            await repository.checkpoint(run["run_id"],token,stage="SEARCHING",artifact_id=str(uuid4()),artifact_hash="a"*64)
        checkpoint=await artifact(fresh_database_url,tmp_path,run,"PREPARING")
        with pytest.raises(MiningConflict,match="freeze first"):
            await repository.checkpoint(run["run_id"],token,stage="VALIDATING",artifact_id=checkpoint.artifact_id,artifact_hash=checkpoint.sha256)
        with pytest.raises(MiningConflict,match="finalized"):
            await repository.terminal(run["run_id"],token,"SUCCEEDED")
        await repository.cancel(run["run_id"])
        await connection.execute("update factor.mining_runs set lease_until=now()-interval '1 second' where run_id=$1::uuid",run["run_id"])
        assert await repository.lease("worker-b") is None
        assert (await repository.get(run["run_id"]))["state"]=="CANCELLED"
    finally:
        await connection.close()
        await repository.close()


@pytest.mark.integration
async def test_holdout_history_cannot_be_reset_by_a_new_run_or_series(fresh_database_url,tmp_path,market_snapshot):
    repository=PostgresMiningRepository(fresh_database_url)
    start=datetime.fromisoformat(market_snapshot["start_at"])+timedelta(days=1)
    end=start+timedelta(days=10)
    scope=dict(instrument_id="EQUITY:CN.SSE:600519",timeframe="1d",start_at=start,end_at=end)
    try:
        first=await repository.create(request(snapshot_id=market_snapshot["snapshot_id"]),"holdout-first")
        grant=await repository.lease("worker-a")
        with pytest.raises(MiningConflict,match="persisted immutable"):
            await repository.holdout_access(first["run_id"],str(grant["lease_token"]),selection_hash="a"*64,**scope)
        await freeze(repository,fresh_database_url,tmp_path,first,grant,"a"*64)
        access=await repository.holdout_access(first["run_id"],str(grant["lease_token"]),selection_hash="a"*64,**scope)
        assert access["state"]=="GRANTED" and not access["prior_seen"]
        assert await repository.holdout_access(first["run_id"],str(grant["lease_token"]),selection_hash="a"*64,**scope)==access
        with pytest.raises(MiningConflict,match="cannot restart"):
            await repository.restart(first["run_id"],str(grant["lease_token"]),reason="missing-checkpoint")
        with pytest.raises(MiningConflict,match="scope changed"):
            await repository.holdout_access(first["run_id"],str(grant["lease_token"]),selection_hash="a"*64,
                **{**scope,"end_at":end+timedelta(days=1)})
        await repository.terminal(first["run_id"],str(grant["lease_token"]),"FAILED",error={"reason":"injected-after-grant"})
        config=request(snapshot_id=market_snapshot["snapshot_id"],research_series_id="new-series-name")
        second=await repository.create(config,"holdout-new-run")
        grant=await repository.lease("worker-b")
        await freeze(repository,fresh_database_url,tmp_path,second,grant,"b"*64)
        denied=await repository.holdout_access(second["run_id"],str(grant["lease_token"]),selection_hash="b"*64,**scope)
        assert denied["state"]=="DENIED" and denied["prior_seen"]
        with pytest.raises(MiningConflict,match="persisted immutable"):
            await repository.holdout_access(second["run_id"],str(grant["lease_token"]),selection_hash="c"*64,**scope)
    finally:
        await repository.close()


@pytest.mark.integration
async def test_data_wait_keeps_run_identity_and_has_a_separate_deadline(fresh_database_url):
    import asyncpg
    repository=PostgresMiningRepository(fresh_database_url)
    config=MiningRequest(source={"provider_id":"eastmoney_public","instrument_id":"EQUITY:CN.SSE:600519"},research_series_id="waiting-fixture")
    run=await repository.create(config,"waiting-source")
    connection=await asyncpg.connect(fresh_database_url)
    try:
        grant=await repository.lease("worker-data")
        await repository.wait_for_data(run["run_id"],str(grant["lease_token"]))
        assert (await repository.get(run["run_id"]))["state"]=="WAITING_FOR_DATA"
        assert (await repository.create(config,"waiting-source"))["run_id"]==run["run_id"]
        await connection.execute("update factor.mining_runs set next_attempt_at=now()-interval '1 second',created_at=now()-interval '301 seconds' where run_id=$1::uuid",run["run_id"])
        next_grant=await repository.lease("worker-data-retry")
        assert next_grant["attempt_count"]==2
        await repository.wait_for_data(run["run_id"],str(next_grant["lease_token"]))
        failed=await repository.get(run["run_id"])
        assert failed["state"]=="FAILED" and failed["error"]["reason"]=="DATA_WAIT_TIMEOUT"
    finally:
        await connection.close()
        await repository.close()
