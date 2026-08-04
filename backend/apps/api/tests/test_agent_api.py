from __future__ import annotations

from fastapi.testclient import TestClient

from apps.api.src.main import create_app


def test_replay_snapshot_runs_two_stage_agent_and_replays_sse(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    with TestClient(create_app()) as client:
        snapshot_response = client.post(
            "/v1/data/snapshots",
            json={
                "provider_id": "parquet_replay",
                "instrument_id": "EQUITY:CN.SSE:600519",
                "timeframe": "1d",
                "bar_limit": 80,
            },
        )
        assert snapshot_response.status_code == 200
        snapshot = snapshot_response.json()["snapshot"]
        assert snapshot["source_profile"] == "REPLAY_DECISION"
        assert snapshot["replayability"] == "REPLAYABLE"
        assert snapshot["closed_bar_count"] == 80

        bars_response = client.get(f"/v1/data/snapshots/{snapshot['snapshot_id']}/bars")
        assert bars_response.status_code == 200
        bars_payload = bars_response.json()
        assert bars_payload["snapshot_id"] == snapshot["snapshot_id"]
        assert bars_payload["closed_bar_count"] == 80
        assert len(bars_payload["bars"]) == 80
        assert bars_payload["bars"][-1]["instrument_id"] == "EQUITY:CN.SSE:600519"

        request = {
            "mode": "research",
            "thread_id": "thread-agent-api",
            "snapshot_id": snapshot["snapshot_id"],
            "snapshot_hash": snapshot["snapshot_hash"],
            "objective": "评估趋势、风险位和可观察条件",
            "idempotency_key": "agent-api-test-0001",
        }
        run_response = client.post("/v1/workspaces/local-default/runs", json=request)
        assert run_response.status_code == 200
        payload = run_response.json()
        assert payload["created"] is True
        run = payload["run"]
        assert run["state"] == "completed"
        assert run["signal"]["status"] == "research_only"
        assert "stop_loss_price" in run["signal"]
        assert run["signal"]["protection_mode"] in {"PRICE", "NO_STOP"}

        repeat = client.post("/v1/workspaces/local-default/runs", json=request)
        assert repeat.status_code == 200
        assert repeat.json()["created"] is False
        assert repeat.json()["run"]["run_id"] == run["run_id"]

        event_response = client.get(f"/v1/runs/{run['run_id']}/events")
        assert event_response.status_code == 200
        assert "event: decision_updated" in event_response.text
        assert "event: run_completed" in event_response.text


def test_capability_api_marks_eastmoney_as_observation_only(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    with TestClient(create_app()) as client:
        response = client.get("/v1/capabilities")

    assert response.status_code == 200
    sources = {item["provider_id"]: item for item in response.json()["sources"]}
    assert sources["eastmoney_public"]["source_profile"] == "LIVE_OBSERVATION"
    assert sources["eastmoney_public"]["allow_order_intent"] is False
    assert sources["parquet_replay"]["source_profile"] == "REPLAY_DECISION"
