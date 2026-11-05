from decimal import Decimal

import pytest

from apps.backtest_service.worker import preparation_environment
from apps.mvp_service.config import MvpResearchSettings
from platforms.trading_hub.adapters.backtest_repository import BacktestRepository
from platforms.trading_hub.application.backtest_worker import BacktestWorker
from platforms.trading_hub.domain.backtest_contracts import BacktestRequest
from tests.integration.test_factor_library import mined  # Reuse the real independently mined fixture.


def worker(repo,fixture,tmp_path,**changes):
    return BacktestWorker(repo,preparation_environment=preparation_environment(MvpResearchSettings(
        backend="postgres",database_url=repo.database_url,artifact_local_dir=fixture.root)),directory=tmp_path/"backtests",**changes)


def logs(tmp_path):
    return [path.read_text(encoding="utf-8",errors="replace")[-2500:] for path in tmp_path.rglob("process.log")]


@pytest.mark.integration
async def test_real_factor_holdout_replays_original_costs_and_survives_rights_change(fresh_database_url,f1_fixture,tmp_path,mined):
    library,_,_,_,publication = mined
    await library.publish(publication,"backtest-factor-publication")
    repo = BacktestRepository(fresh_database_url)
    try:
        payload = BacktestRequest(mode="FACTOR",resource_id=publication.factor_id,revision=publication.revision,
            snapshot_id=f1_fixture.snapshot["snapshot_id"],scope="FACTOR_HOLDOUT_REPLAY")
        run = await repo.create(payload,"holdout-replay-fixed")
        assert await worker(repo,f1_fixture,tmp_path).run_once()
        saved = await repo.get(run["run_id"])
        assert saved["state"] == "SUCCEEDED",(saved,logs(tmp_path))
        report = saved["report"]
        assert report["reproduction"]["matched"] and not report["scope"]["independent_test"]
        assert report["scope"]["interpretation"] == "REPLAY_OF_ALREADY_EXPOSED_HOLDOUT"
        assert report["resource"]["factor"]["revision"] == publication.revision
        assert len(report["equity_curve"]) < 100
        from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
        changed=BacktestRequest.model_validate({**payload.model_dump(mode="json"),
            "execution":ExecutionConfig(minimum_commission="6").model_dump(mode="json")})
        refused=await repo.create(changed,"holdout-changed-costs")
        await worker(repo,f1_fixture,tmp_path).run_once()
        assert (await repo.get(refused["run_id"]))["state"]=="FAILED"
        from apps.api.tests.test_user_strategy_authoring_api import _source
        from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
        from platforms.factor_hub.domain.mining_contracts import canonical_hash
        authoring = PostgresUserStrategyAuthoringService(fresh_database_url,factor_library=library)
        try:
            profile=f1_fixture.snapshot["provenance"]["data_use"]["data_profile_id"]
            source=_source().replace("EQUITY:SSE:600519",f1_fixture.bars[0].instrument_id).replace("development-profile",profile)
            source=source.replace('inputs={"ema_fast": 6, "ema_slow": 20}',
                'inputs={"factors": {"alpha": {"factor_id": "'+str(publication.factor_id)+'", "revision": '+str(publication.revision)+'}}}')
            source=source.replace("ctx.close > ctx.ema(20)",'ctx.factor("alpha") > 0').replace("ctx.close < ctx.ema(20)",'ctx.factor("alpha") <= 0')
            strategy=await authoring.create("Frozen factor backtest")
            await authoring.save_draft(strategy["strategy_id"],source)
            await authoring.validate(strategy["strategy_id"])
            await authoring.publish(strategy["strategy_id"])
            strategy_request=BacktestRequest(mode="USER_STRATEGY",resource_id=strategy["strategy_id"],revision=1,
                snapshot_id=f1_fixture.snapshot["snapshot_id"],scope="EXPLORATORY")
            referenced=await repo.create(strategy_request,"factor-referenced-backtest")
            await worker(repo,f1_fixture,tmp_path).run_once()
            referenced=await repo.get(referenced["run_id"])
            assert referenced["state"]=="SUCCEEDED",(referenced,logs(tmp_path))
            values=await library.evaluate(str(publication.factor_id),publication.revision,snapshot_id=f1_fixture.snapshot["snapshot_id"])
            assert referenced["report"]["replay_proof"]["factor_values_hash"]["alpha"]==canonical_hash(values["values"])
            assert referenced["report"]["replay_proof"]["factor_references"]["alpha"]==values["reference"]
        finally:
            await authoring.close()
        pool = await repo.pool()
        await pool.execute("update market.data_profiles set allow_research=false where provider_id='parquet_replay'")
        denied = await repo.create(payload,"holdout-new-denied")
        assert await worker(repo,f1_fixture,tmp_path).run_once()
        assert (await repo.get(denied["run_id"]))["error_reason"] == "DATA_USE_DENIED"
        await repo.close()
        assert await repo.get(run["run_id"]) == saved
    finally:
        await repo.close()


@pytest.mark.integration
async def test_real_dsl_backtest_uses_filled_position_and_persisted_template(fresh_database_url,f1_fixture,tmp_path):
    from apps.api.tests.test_user_strategy_authoring_api import _source
    from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
    authoring = PostgresUserStrategyAuthoringService(fresh_database_url)
    repo = BacktestRepository(fresh_database_url)
    try:
        profile = f1_fixture.snapshot["provenance"]["data_use"]["data_profile_id"]
        source = _source().replace("EQUITY:SSE:600519",f1_fixture.bars[0].instrument_id).replace("development-profile",profile)
        source = source.replace("ctx.close > ctx.ema(20)","ctx.position() == 0").replace("ctx.close < ctx.ema(20)","ctx.position() > 0")
        strategy = await authoring.create("Position-aware replay")
        await authoring.save_draft(strategy["strategy_id"],source)
        await authoring.validate(strategy["strategy_id"])
        await authoring.publish(strategy["strategy_id"])
        await authoring.save_draft(strategy["strategy_id"],"invalid later draft")
        payload = BacktestRequest(mode="USER_STRATEGY",resource_id=strategy["strategy_id"],revision=1,
            snapshot_id=f1_fixture.snapshot["snapshot_id"],scope="EXPLORATORY")
        run = await repo.create(payload,"position-aware-backtest")
        await worker(repo,f1_fixture,tmp_path).run_once()
        result = await repo.get(run["run_id"])
        assert result["state"] == "SUCCEEDED",(result,logs(tmp_path))
        report = result["report"]
        assert report["decisions"][1]["action"] == "EXIT_LONG"
        assert Decimal(report["decisions"][1]["position_quantity"]) > 0
        assert report["trades"][0]["index"] == 1 and report["trades"][1]["index"] == 2
        assert Decimal(report["metrics"]["total_fees"]) > 0
        assert report["resource"]["revision"] == 1 and report["sampling"]["timeframe"] == "1d"
        assert report["scope"]["interpretation"] == "EXPLORATORY_REPLAY"
    finally:
        await authoring.close()
        await repo.close()


@pytest.mark.integration
async def test_real_worker_budget_and_cancel_stop_calculation(fresh_database_url,f1_fixture,tmp_path,monkeypatch):
    from uuid import uuid4
    repo = BacktestRepository(fresh_database_url)
    try:
        payload = BacktestRequest(mode="USER_STRATEGY",resource_id=str(uuid4()),revision=1,
            snapshot_id=f1_fixture.snapshot["snapshot_id"],scope="EXPLORATORY")
        run = await repo.create(payload,"startup-budget-test")
        await worker(repo,f1_fixture,tmp_path,prepare_seconds=.01).run_once()
        result = await repo.get(run["run_id"])
        assert result["state"] == "BUDGET_EXHAUSTED" and result["error_reason"] == "WALL_TIME_LIMIT"
        assert result["report"] is None
        cancelled=await repo.create(payload,"cancel-active-worker")
        lease=repo.lease
        async def cancel_after_lease(owner):
            grant=await lease(owner)
            await repo.cancel(str(grant["run_id"]))
            return grant
        monkeypatch.setattr(repo,"lease",cancel_after_lease)
        await worker(repo,f1_fixture,tmp_path).run_once()
        stopped=await repo.get(cancelled["run_id"])
        assert stopped["state"]=="CANCELLED" and stopped["report"] is None
    finally:
        await repo.close()
