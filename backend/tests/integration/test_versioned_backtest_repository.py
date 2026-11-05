import asyncio
from uuid import uuid4

import pytest

from platforms.trading_hub.adapters.backtest_repository import BacktestRepository,BacktestConflict
from platforms.trading_hub.domain.backtest_contracts import BacktestRequest


def request(**changes):
    return BacktestRequest.model_validate({"mode":"USER_STRATEGY","resource_id":str(uuid4()),"revision":1,
        "snapshot_id":str(uuid4()),"scope":"EXPLORATORY",**changes})


@pytest.mark.integration
async def test_queue_concurrency_lease_fencing_and_immutable_report(fresh_database_url):
    repo = BacktestRepository(fresh_database_url)
    try:
        payload = request()
        repeated = await asyncio.gather(*(repo.create(payload,"repeated-request") for _ in range(8)))
        assert len({item["run_id"] for item in repeated}) == 1
        with pytest.raises(BacktestConflict,match="different backtest"):
            await repo.create(payload.model_copy(update={"revision":2}),"repeated-request")
        run_id = repeated[0]["run_id"]
        grants = await asyncio.gather(repo.lease("worker-a"),repo.lease("worker-b"))
        assert sum(item is not None for item in grants) == 1
        first = next(item for item in grants if item is not None)
        pool = await repo.pool()
        await pool.execute("update trading.versioned_backtest_runs set lease_until=clock_timestamp()-interval '1 second' where run_id=$1::uuid",run_id)
        second = await repo.lease("replacement")
        assert second["attempt_count"] == 2 and second["lease_token"] != first["lease_token"]
        assert await repo.heartbeat(run_id,str(first["lease_token"])) is None
        assert not await repo.finish(run_id,str(first["lease_token"]),state="SUCCEEDED",report={"cash":"999"})
        report = {"schema_version":"fixture","cash":"1090","metrics":{"sharpe":None}}
        assert await repo.finish(run_id,str(second["lease_token"]),state="SUCCEEDED",report=report)
        assert not await repo.finish(run_id,str(second["lease_token"]),state="FAILED")
        saved = await repo.get(run_id)
        assert saved["report"] == report and saved["state"] == "SUCCEEDED"
        assert (await repo.create(payload,"repeated-request")) == saved
        assert (await repo.cancel(run_id)) == saved
        assert (await repo.list())["items"][0]["report"] is None
        await repo.close()
        assert await repo.get(run_id) == saved
        assert await pool_is_new(repo,run_id)
    finally:
        await repo.close()


async def pool_is_new(repo,run_id):
    pool = await repo.pool()
    states = await pool.fetch("select state from trading.versioned_backtest_attempts where run_id=$1::uuid order by attempt",run_id)
    return [row["state"] for row in states] == ["INTERRUPTED","SUCCEEDED"]


@pytest.mark.integration
async def test_cancel_budget_attempts_and_tenant_scope(fresh_database_url):
    repo = BacktestRepository(fresh_database_url)
    other = BacktestRepository(fresh_database_url,str(uuid4()))
    try:
        cancelled = await repo.create(request(),"cancel-before-start")
        assert (await repo.cancel(cancelled["run_id"]))["state"] == "CANCELLED"
        assert await repo.lease("worker") is None
        run = await repo.create(request(),"bounded-crashes")
        pool = await repo.pool()
        for attempt in range(3):
            grant = await repo.lease("crashing-worker")
            assert grant["attempt_count"] == attempt+1
            await pool.execute("update trading.versioned_backtest_runs set lease_until=clock_timestamp()-interval '1 second' where run_id=$1::uuid",run["run_id"])
        assert await repo.lease("fourth-worker") is None
        assert (await repo.get(run["run_id"]))["state"] == "FAILED"
        assert await other.get(run["run_id"]) is None
        assert await other.cancel(run["run_id"]) is None
        assert not await other.finish(run["run_id"],str(grant["lease_token"]),state="FAILED")
        run = await repo.create(request(),"cancel-running")
        grant = await repo.lease("worker")
        assert (await repo.cancel(run["run_id"]))["cancel_requested"]
        assert await repo.finish(run["run_id"],str(grant["lease_token"]),state="SUCCEEDED",report={"ignored":True})
        assert (await repo.get(run["run_id"]))["state"] == "CANCELLED"
        assert (await repo.get(run["run_id"]))["report"] is None
    finally:
        await repo.close()
        await other.close()


@pytest.mark.integration
async def test_api_queues_explicit_revision_without_computing(fresh_database_url):
    import httpx
    from apps.api.src.main import create_app
    repo = BacktestRepository(fresh_database_url)
    app = create_app()
    app.state.backtest_repository = repo
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as client:
            caps = (await client.get("/v1/versioned-backtests/capabilities")).json()
            assert not caps["holdout_replay_is_new_independent_test"]
            payload = request().model_dump(mode="json")
            response = await client.post("/v1/versioned-backtests",json=payload,headers={"Idempotency-Key":"api-backtest-key"})
            assert response.status_code == 202,response.text
            run = response.json()["run"]
            assert run["state"] == "QUEUED" and run["attempt_count"] == 0 and run["report"] is None
            bad = await client.post("/v1/versioned-backtests",json={**payload,"revision":2},headers={"Idempotency-Key":"api-backtest-key"})
            assert bad.status_code == 409
            bad = await client.post("/v1/versioned-backtests",json={**payload,"revision":"latest"},headers={"Idempotency-Key":"bad-revision"})
            assert bad.status_code == 422
            assert (await client.get("/v1/versioned-backtests" )).json()["total"] == 1
            assert (await client.post(f'/v1/versioned-backtests/{run["run_id"]}/cancel')).json()["run"]["state"] == "CANCELLED"
            assert (await client.get('/v1/versioned-backtests/'+str(uuid4()))).status_code == 404
            assert (await client.get(f'/v1/versioned-backtests/{run["run_id"]}/report')).status_code == 409
            completed=await repo.create(request(),"api-export-report")
            grant=await repo.lease("report-export")
            report={"unavailable":None,"numeric_representation":12.0,"cash":"1090.00"}
            await repo.finish(completed["run_id"],str(grant["lease_token"]),state="SUCCEEDED",report=report)
            exported=await client.get(f'/v1/versioned-backtests/{completed["run_id"]}/report')
            assert exported.status_code==200 and 'attachment' in exported.headers['content-disposition']
            from platforms.factor_hub.domain.mining_contracts import canonical_hash
            assert canonical_hash(exported.json()['report'])==exported.json()['report_hash']
    finally:
        await repo.close()
