from __future__ import annotations

from fastapi.testclient import TestClient

from apps.api.src.main import create_app
from platforms.factor_hub.application.mvp_research_service import replay_ohlc_backtest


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
    assert pending.status_code == 201
    # A cache-only development deployment queues collection.  A durable
    # deployment with ClickHouse history may immediately resolve the same
    # request to a verified immutable snapshot instead.
    body = pending.json()
    assert body.get("state") == "PENDING" or body["run"]["snapshot_id"]
