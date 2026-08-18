from __future__ import annotations

from fastapi.testclient import TestClient

from apps.api.src.main import create_app
from platforms.factor_hub.application.mvp_research_service import MvpResearchService, _Snapshot, replay_ohlc_backtest
from platforms.factor_hub.application.strategy_runtime import positions_for_strategy, strategy_signal


def test_backtest_replay_generates_auditable_buy_and_sell_fills() -> None:
    bars = tuple(
        {
            "open_time": f"2026-01-0{index + 1}T00:00:00+00:00",
            "open": str(open_price),
            "close": str(close_price),
        }
        for index, (open_price, close_price) in enumerate(((10, 10), (10, 11), (11, 12), (13, 13)))
    )

    result = replay_ohlc_backtest(
        bars=bars,
        positions=[0.0, 1.0, 0.0, 0.0],
        initial_cash=1_000.0,
        initial_position=0.0,
    )

    assert result["metrics"]["initial_equity"] == 1_000.0
    assert result["metrics"]["trade_count"] == 2
    assert [trade["side"] for trade in result["trades"]] == ["BUY", "SELL"]
    assert result["trades"][0]["price"] == 11.0
    assert result["trades"][1]["price"] == 13.0
    assert result["metrics"]["final_equity"] > 1_000.0


def test_strategy_runtime_emits_canonical_protection_fields_and_applies_its_own_risk_cap() -> None:
    positions = positions_for_strategy(
        [0.02, 0.8, -0.9, 0.01],
        {"entry_threshold": 0.05},
        {"flat_threshold": 0.05},
        {"max_target_exposure": 0.4, "stop_loss_price": None, "take_profit_price": "12.5", "time_in_force": "DAY"},
    )

    assert positions == [0.0, 0.4, -0.4, 0.0]
    signal = strategy_signal(
        strategy_id="strategy-1", strategy_revision=2, factor_id="factor-1", provider_id="eastmoney_public",
        instrument_id="EQUITY:CN.SSE:600519", asset_class="EQUITY", timeframe="1d", snapshot_id="snapshot-1",
        snapshot_hash="a" * 64, open_time="2026-08-14T00:00:00+00:00", bar_revision=3,
        target_exposure=positions[-1],
        risk_rules={"max_target_exposure": 0.4, "stop_loss_price": None, "take_profit_price": "12.5", "time_in_force": "DAY"},
    )

    assert signal["schema_version"] == "strategy.trade_signal.v1"
    assert "stop_loss_price" in signal and signal["stop_loss_price"] is None
    assert signal["take_profit_price"] == "12.5"
    assert signal["action"] == "EXIT_TO_FLAT"
    assert signal["execution_scope"] == "RESEARCH"


def test_memory_strategy_lifecycle_has_the_same_public_contract_as_postgres() -> None:
    async def exercise() -> None:
        service = MvpResearchService(None, None)  # type: ignore[arg-type]
        snapshot = _Snapshot(
            snapshot_id="snapshot-1", provider_id="eastmoney_public", instrument_id="EQUITY:CN.SSE:600519",
            timeframe="1d", content_hash="a" * 64, created_at="2026-08-14T00:00:00+00:00",
            bars=tuple(
                {
                    "open_time": f"2026-08-{day:02d}T00:00:00+00:00", "revision": 1,
                    "open": str(10 + day), "close": str(10 + day),
                }
                for day in range(1, 5)
            ),
        )
        service._snapshots[snapshot.snapshot_id] = snapshot
        service._factors["factor-1"] = {
            "factor_id": "factor-1", "revision": 1, "formula": "EMA_SPREAD", "state": "PUBLISHED",
            "snapshot_id": snapshot.snapshot_id, "snapshot_hash": snapshot.content_hash,
            "positions": [0.0, 0.2, 0.8, 0.6],
        }

        strategy = await service.create_strategy("factor-1", "test strategy", {"max_target_exposure": 0.4})
        assert strategy["revision_state"] == "PUBLISHED"
        assert strategy["snapshot_hash"] == snapshot.content_hash
        assert strategy["last_signal"]["stop_loss_price"] is None
        assert strategy["signal_count"] == 1

        revised = await service.create_strategy_revision(
            strategy["strategy_id"], "factor-1", {"max_target_exposure": 0.2, "stop_loss_price": 12.5}, "cap reduction",
        )
        assert revised["revision"] == 2
        assert revised["risk_rules"]["stop_loss_price"] == "12.5"
        replay = await service.create_backtest("strategy", revised["strategy_id"], 1_000, 0)
        assert replay["strategy_revision"] == 2

    import asyncio
    asyncio.run(exercise())


def test_memory_factor_delete_removes_unreferenced_factor_and_protects_strategy_input() -> None:
    async def exercise() -> None:
        service = MvpResearchService(None, None)  # type: ignore[arg-type]
        service._factors["discard-me"] = {
            "factor_id": "discard-me", "revision": 1, "formula": "NOISY_FORMULA", "state": "VALIDATED",
            "family": "test", "engine_id": "deterministic_baseline_v1", "metrics": {},
            "coefficient_summary": {}, "coefficient_series": [], "equity_curve": [], "trades": [],
            "snapshot_id": "snapshot-1", "snapshot_hash": "a" * 64,
        }

        deleted = await service.delete_factor("discard-me")
        assert deleted is not None
        assert deleted["state"] == "REVOKED"
        assert await service.list_factors() == []
        assert await service.delete_factor("missing") is None

        service._factors["strategy-input"] = {
            "factor_id": "strategy-input", "revision": 1, "formula": "EMA_SPREAD", "state": "PUBLISHED",
            "family": "test", "engine_id": "deterministic_baseline_v1", "metrics": {},
            "coefficient_summary": {}, "coefficient_series": [], "equity_curve": [], "trades": [],
            "snapshot_id": "snapshot-1", "snapshot_hash": "a" * 64, "positions": [0.0],
        }
        service._strategies["strategy-1"] = {"strategy_id": "strategy-1", "factor_id": "strategy-input"}
        try:
            await service.delete_factor("strategy-input")
        except ValueError as exc:
            assert "策略版本引用" in str(exc)
        else:
            raise AssertionError("a factor referenced by a strategy must not be deletable")

    import asyncio
    asyncio.run(exercise())


def test_research_mvp_exposes_real_empty_state_and_collector_pending(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("MARKET_CACHE_BACKEND", "memory")
    monkeypatch.setenv("MVP_RESEARCH_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("AGENT_ANALYSIS_ENGINE", "deterministic")
    with TestClient(create_app()) as client:
        capabilities = client.get("/v1/factor-capabilities")
        engines = client.get("/v1/factor-engines")
        overview = client.get("/v1/workspace/overview")
        factors = client.get("/v1/factors")
        active_run = client.get("/v1/factor-runs/active")
        low_budget = client.post(
            "/v1/factor-runs",
            json={
                "provider_id": "eastmoney_public",
                "instrument_id": "EQUITY:CN.SSE:600519",
                "timeframe": "1d",
                "bar_limit": 3_000,
                "engine_id": "alpha_master_rl_v1",
                "train_steps": 4,
            },
        )
        pending = client.post(
            "/v1/factor-runs",
            json={
                "provider_id": "eastmoney_public",
                "instrument_id": "EQUITY:CN.SSE:600519",
                "timeframe": "1d",
                "bar_limit": 80,
            },
        )

    assert capabilities.status_code == 200
    assert capabilities.json()["requires_closed_bars"] is True
    assert engines.status_code == 200
    assert engines.json()["engines"][0]["engine_id"] == "deterministic_baseline_v1"
    assert engines.json()["engines"][1]["engine_id"] == "alpha_master_rl_v1"
    assert overview.status_code == 200
    assert overview.json()["overview"]["factor_runs"] == 0
    assert factors.json()["factors"] == []
    assert active_run.status_code == 200
    assert active_run.json()["run"] is None
    assert low_budget.status_code == 422
    assert pending.status_code == 201
    # A cache-only development deployment queues collection.  A durable
    # deployment with ClickHouse history may immediately resolve the same
    # request to a verified immutable snapshot instead.
    body = pending.json()
    assert body.get("state") == "PENDING" or body["run"]["snapshot_id"]
