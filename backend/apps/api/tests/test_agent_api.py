from __future__ import annotations

import json
import time

from fastapi.testclient import TestClient

from apps.api.src.main import create_app
from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import (
    OpenAICompatibleTwoStageEngine,
)


def wait_for_terminal_run(client: TestClient, run_id: str) -> dict[str, object]:
    """Drive the TestClient loop until the HTTP-enqueued analysis has finished."""
    for _ in range(100):
        response = client.get(f"/v1/runs/{run_id}")
        assert response.status_code == 200
        run = response.json()["run"]
        if run["state"] in {"completed", "failed", "cancelled"}:
            return run
        time.sleep(0.01)
    raise AssertionError(f"Agent run {run_id} did not reach a terminal state")


def test_replay_snapshot_runs_two_stage_agent_and_replays_sse(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("AGENT_ANALYSIS_ENGINE", "deterministic")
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
        catalogue = client.get('/v1/workspaces/local-default/runs?limit=1').json()
        assert catalogue['total'] == 1 and len(catalogue['items']) == 1
        assert catalogue['items'][0]['run_id'] == payload['run']['run_id']
        assert 'diagnosis' not in catalogue['items'][0] and 'snapshot' not in catalogue['items'][0]
        assert client.get('/v1/workspaces/other/runs').json()['total'] == 0
        assert client.get('/v1/workspaces/local-default/runs?limit=101').status_code == 422
        initial_run = payload["run"]
        assert initial_run["state"] == "created"
        run = wait_for_terminal_run(client, initial_run["run_id"])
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
        assert "event: analysis_message" in event_response.text
        assert "阶段一已提交给" in event_response.text
        assert "event: run_completed" in event_response.text


def test_capability_api_marks_eastmoney_as_observation_only(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("AGENT_ANALYSIS_ENGINE", "deterministic")
    with TestClient(create_app()) as client:
        response = client.get("/v1/capabilities")

    assert response.status_code == 200
    sources = {item["provider_id"]: item for item in response.json()["sources"]}
    assert sources["eastmoney_public"]["source_profile"] == "LIVE_OBSERVATION"
    assert sources["eastmoney_public"]["allow_order_intent"] is False
    assert sources["parquet_replay"]["source_profile"] == "REPLAY_DECISION"
    models = {item["provider_id"]: item for item in response.json()["model_providers"]}
    assert models["deterministic"]["capabilities"] == {
        "streaming": "NONE",
        "tool_loop": "SERVER_ORCHESTRATED",
        "visible_output": "FINAL_ONLY",
    }


def test_snapshot_survives_input_cache_clear_and_incremental_run_links_parent(monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("AGENT_ANALYSIS_ENGINE", "deterministic")
    monkeypatch.setenv("AGENT_AUDIT_DIR", str(tmp_path / "agent-audit"))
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
        snapshot = snapshot_response.json()["snapshot"]
        client.app.state.agent_services.inputs._snapshots.clear()
        restored = client.get(f"/v1/data/snapshots/{snapshot['snapshot_id']}/bars")
        assert restored.status_code == 200
        assert len(restored.json()["bars"]) == 80

        first_request = {
            "mode": "research",
            "snapshot_id": snapshot["snapshot_id"],
            "snapshot_hash": snapshot["snapshot_hash"],
            "objective": "Review closed-bar trend and risk conditions",
            "idempotency_key": "agent-incremental-first-0001",
        }
        first = client.post("/v1/workspaces/incremental-workspace/runs", json=first_request)
        assert first.status_code == 200
        first_run = wait_for_terminal_run(client, first.json()["run"]["run_id"])
        second_request = {**first_request, "idempotency_key": "agent-incremental-child-0002"}
        second = client.post(
            "/v1/workspaces/incremental-workspace/incremental-runs",
            json=second_request,
        )
        assert second.status_code == 200
        initial_second_run = second.json()["run"]
        assert initial_second_run["parent_run_id"] == first_run["run_id"]
        second_run = wait_for_terminal_run(client, initial_second_run["run_id"])
        assert second_run["parent_run_id"] == first_run["run_id"]
        events = client.get(f"/v1/runs/{second_run['run_id']}/events").text
        assert '"new_closed_bar_count":0' in events

    snapshot_file = tmp_path / "agent-audit" / "snapshots" / f"{snapshot['snapshot_id']}.json"
    run_file = tmp_path / "agent-audit" / "runs" / f"{second_run['run_id']}.json"
    assert len(json.loads(snapshot_file.read_text(encoding="utf-8"))["closed_bars"]) == 80
    artifact_kinds = [item["artifact_kind"] for item in json.loads(run_file.read_text(encoding="utf-8"))["artifacts"]]
    assert "engine_audit" in artifact_kinds
    assert "stage2" in artifact_kinds


def test_openai_compatible_engine_executes_real_two_stage_contract(monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("AGENT_ANALYSIS_ENGINE", "deterministic")
    monkeypatch.setenv("AGENT_AUDIT_DIR", str(tmp_path / "agent-audit"))

    def fake_completion(request: dict[str, object]) -> dict[str, object]:
        user_payload = json.loads(request["messages"][1]["content"])
        if "validated_stage1_diagnosis" not in user_payload:
            result = {
                "stage": "stage1",
                "trend": {"direction": "BULLISH", "label": "uptrend"},
                "market_structure": "higher highs in the closed-bar sample",
                "volatility": {"label": "moderate"},
                "key_levels": {"support": "770.00", "resistance": "790.00"},
                "confidence": 72,
                "quality": "AVAILABLE",
                "source_profile": "REPLAY_DECISION",
                "evidence": [
                    {
                        "node_id": "1.1",
                        "question": "What is the current trend?",
                        "answer": "BULLISH",
                        "bar_range": "K20-K1",
                        "reason": "Recent closed bars retained an upward structure.",
                    }
                ],
            }
        else:
            result = {
                "stage": "stage2",
                "stance": "Cautious bullish research observation",
                "trade_action": "ENTER_LONG",
                "side": "BUY",
                "position_effect": "AUTO",
                "order_kind": "LIMIT",
                "entry_price": "780.00",
                "stop_loss_price": "770.00",
                "protection_mode": "PRICE",
                "take_profits": ["800.00"],
                "confidence": 70,
                "invalidation_condition": "A closed bar below 770.00 invalidates the setup.",
                "decision_trace": [
                    {
                        "node_id": "2.1",
                        "question": "Does the Stage 1 structure support the setup?",
                        "answer": "Yes",
                        "bar_range": "K20-K1",
                        "reason": "The decision follows the validated Stage 1 diagnosis.",
                    }
                ],
            }
        return {"choices": [{"message": {"content": json.dumps(result)}}], "usage": {"total_tokens": 123}}

    with TestClient(create_app()) as client:
        client.app.state.agent_services.runs._engine = OpenAICompatibleTwoStageEngine(
            base_url="https://llm.example.test/v1",
            api_key="test-only",
            model="test-model",
            request_json=fake_completion,
        )
        snapshot = client.post(
            "/v1/data/snapshots",
            json={
                "provider_id": "parquet_replay",
                "instrument_id": "EQUITY:CN.SSE:600519",
                "timeframe": "1d",
                "bar_limit": 80,
            },
        ).json()["snapshot"]
        response = client.post(
            "/v1/workspaces/llm-workspace/runs",
            json={
                "mode": "research",
                "snapshot_id": snapshot["snapshot_id"],
                "snapshot_hash": snapshot["snapshot_hash"],
                "objective": "Produce a cautious two-stage research decision",
                "idempotency_key": "agent-llm-two-stage-0001",
            },
        )
        run = wait_for_terminal_run(client, response.json()["run"]["run_id"])
    assert response.status_code == 200
    assert run["state"] == "completed"
    assert run["decision"]["trade_action"] == "ENTER_LONG"
    assert run["signal"]["decision_policy_version"] == "openai_compatible_two_stage_v1"
    assert run["signal"]["stop_loss_price"] == "770.00"
