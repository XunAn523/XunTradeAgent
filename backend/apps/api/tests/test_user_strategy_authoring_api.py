from __future__ import annotations

import json

from fastapi.testclient import TestClient

from apps.api.src.main import create_app


def _source() -> str:
    return json.dumps({
        "schema_version": "xsdl.v1",
        "name": "test user-authored strategy",
        "scope": {
            "instrument_ids": ["EQUITY:SSE:600519"],
            "asset_class": "EQUITY",
            "timeframe": "1d",
            "trigger": "ON_CLOSED_BAR",
            "data_profile_id": "development-profile",
        },
        "inputs": {"ema_fast": 6, "ema_slow": 20},
        "rules": {
            "entry_long": "ema_fast > ema_slow",
            "exit_long": "ema_fast < ema_slow",
            "entry_short": False,
            "exit_short": False,
        },
        "portfolio": {"target_exposure": 0.2, "allow_short": False},
        "order_template": {
            "order_type": "MARKET",
            "time_in_force": "DAY",
            "stop_loss_price": None,
            "take_profit_price": None,
        },
        "routing": {
            "execution_scope": "RESEARCH",
            "connection_id": None,
            "account_binding_id": None,
        },
    })


def test_user_strategy_authoring_publishes_an_immutable_revision(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("MVP_RESEARCH_BACKEND", "memory")
    monkeypatch.setenv("STRATEGY_STATE_BACKEND", "memory")
    monkeypatch.setenv("TRADING_STATE_BACKEND", "memory")
    with TestClient(create_app()) as client:
        created = client.post("/v1/user-strategies", json={"name": "My XSDL"})
        assert created.status_code == 201
        strategy_id = created.json()["strategy"]["strategy_id"]

        saved = client.put(f"/v1/user-strategies/{strategy_id}/draft", json={"source_text": _source()})
        assert saved.status_code == 200
        validated = client.post(f"/v1/user-strategies/{strategy_id}/validate")
        assert validated.status_code == 200
        assert validated.json()["validation"]["valid"] is True

        published = client.post(f"/v1/user-strategies/{strategy_id}/publish")
        assert published.status_code == 200
        result = published.json()["strategy"]
        assert result["current_revision"] == 1
        assert result["revisions"][0]["revision_hash"]

        bound = client.post(
            f"/v1/user-strategies/{strategy_id}/revisions/1/binding",
            json={"channel": "RESEARCH", "connection_id": None, "account_binding_id": None, "asset_class": "EQUITY"},
        )
        assert bound.status_code == 200
        assert bound.json()["route_preview"]["valid"] is True


def test_trading_connection_requires_explicit_account(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("TRADING_STATE_BACKEND", "memory")
    with TestClient(create_app()) as client:
        connections = client.get("/v1/trading/connections")
        assert connections.status_code == 200
        assert connections.json()["connections"][0]["connection_id"] == "paper_local"
        accounts = client.get("/v1/trading/connections/paper_local/accounts")
        assert accounts.status_code == 200
        assert accounts.json()["accounts"][0]["account_binding_id"] == "paper_default"
