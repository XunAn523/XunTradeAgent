from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from apps.api.tests.test_user_strategy_authoring_api import _source
from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService, SnapshotRequest
from platforms.data_hub.domain.data_use import DataUseDeniedError
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
from platforms.strategy_hub.application.runtime_service import UserStrategyRuntimeService


@pytest.mark.integration
async def test_published_strategy_evaluates_immutably_and_survives_restart(fresh_database_url, tmp_path):
    import asyncio
    import asyncpg
    pytest.importorskip("pyarrow")
    bars = AnalysisInputGateway._builtin_replay_bars("EQUITY:CN.SSE:600519", CanonicalTimeframe.D1, 60)
    bars = tuple(replace(bar, source=replace(bar.source, provider_id="eastmoney_public")) for bar in bars)
    query = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=bars)))
    snapshots = DatasetSnapshotService(database_url=fresh_database_url, artifact_store=FilesystemArtifactStore(tmp_path), query_bars=query, history_reader=None)
    authoring = PostgresUserStrategyAuthoringService(fresh_database_url)
    def runtime():
        return UserStrategyRuntimeService(database_url=fresh_database_url, authoring=authoring, snapshots=snapshots)
    service = runtime()
    try:
        snapshot = await snapshots.create(SnapshotRequest("eastmoney_public", bars[0].instrument_id,
            CanonicalTimeframe.D1, min_bars=40, max_bars=60), idempotency_key="strategy-runtime-input")
        profile_id = snapshot["provenance"]["data_use"]["data_profile_id"]
        source = _source().replace("EQUITY:SSE:600519", bars[0].instrument_id).replace("development-profile", profile_id)
        strategy_id = (await authoring.create("Runtime acceptance"))["strategy_id"]
        await authoring.save_draft(strategy_id, source)
        await authoring.validate(strategy_id)
        published = await authoring.publish(strategy_id)
        assert published["revisions"][0]["compiler_version"] == "python_strategy.v2"
        inputs = dict(snapshot_id=snapshot["snapshot_id"], as_of=bars[-1].close_time,
                      position={"context_id": "research", "version": "v1", "quantity": 0, "cash": 100000})
        first = await service.evaluate(strategy_id, 1, **inputs, idempotency_key="runtime-fixed-input")
        assert first["result"]["state"] == "SUCCEEDED" and first["result"]["target_exposure"] == 0.2
        assert first["result"]["channel"] == "RESEARCH" and first["result"]["stop_loss_price"] is None
        await authoring.save_draft(strategy_id, "invalid new draft")
        repeats = await asyncio.gather(*(service.evaluate(strategy_id, 1, **inputs, idempotency_key="runtime-fixed-input") for _ in range(4)))
        assert all(run == first for run in repeats)
        concurrent_input = {**inputs, "as_of": bars[30].close_time}
        concurrent = await asyncio.gather(*(service.evaluate(strategy_id, 1, **concurrent_input, idempotency_key="runtime-concurrent") for _ in range(4)))
        assert len({run["run_id"] for run in concurrent}) == 1
        changed_bars = tuple(replace(bar, open=bar.open * 10, high=bar.high * 10, low=bar.low * 10, close=bar.close * 10) if index > 30 else bar for index, bar in enumerate(bars))
        query.execute.return_value = SimpleNamespace(bars=changed_bars)
        future_snapshot = await snapshots.create(SnapshotRequest("eastmoney_public", bars[0].instrument_id,
            CanonicalTimeframe.D1, min_bars=40, max_bars=60), idempotency_key="strategy-runtime-changed-future")
        future = await service.evaluate(strategy_id, 1, **{**concurrent_input, "snapshot_id": future_snapshot["snapshot_id"]}, idempotency_key="runtime-causality")
        for key in ("rules", "action", "target_exposure", "expression_ir_hash"):
            assert concurrent[0]["result"][key] == future["result"][key]
        with pytest.raises(ValueError, match="different evaluation"):
            await service.evaluate(strategy_id, 1, **{**inputs, "position": {**inputs["position"], "quantity": 1}}, idempotency_key="runtime-fixed-input")
        warmup = await service.evaluate(strategy_id, 1, **{**inputs, "as_of": bars[4].close_time}, idempotency_key="runtime-warmup")
        assert warmup["result"]["reason"] == "WARMUP_REQUIRED"
        await service.close()
        service = runtime()
        assert await service.get(first["run_id"]) == first
        with pytest.raises(ValueError, match="revision was not found"):
            await service.evaluate(strategy_id, 2, **inputs, idempotency_key="runtime-unpublished")
        connection = await asyncpg.connect(fresh_database_url)
        await connection.execute("update market.data_profiles set allow_research=false where provider_id='eastmoney_public'")
        await connection.close()
        with pytest.raises(DataUseDeniedError):
            await service.evaluate(strategy_id, 1, **inputs, idempotency_key="runtime-restricted")
        assert await service.get(first["run_id"]) == first
    finally:
        await service.close()
        await authoring.close()
        await snapshots.close()
