from __future__ import annotations

from fastapi.testclient import TestClient

from apps.api.src.main import create_app


def test_research_mvp_exposes_real_empty_state_and_collector_pending(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("AGENT_ANALYSIS_ENGINE", "deterministic")
    with TestClient(create_app()) as client:
        capabilities = client.get("/v1/factor-capabilities")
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
    assert overview.status_code == 200
    assert overview.json()["overview"]["factor_runs"] == 0
    assert factors.json()["factors"] == []
    assert pending.status_code == 201
    assert pending.json()["state"] == "PENDING"
