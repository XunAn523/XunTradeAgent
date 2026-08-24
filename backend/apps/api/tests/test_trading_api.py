from __future__ import annotations

from fastapi.testclient import TestClient

from apps.api.src.main import create_app


def test_trading_terminal_exposes_a_safe_paper_broker(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("TRADING_STATE_BACKEND", "memory")
    with TestClient(create_app()) as client:
        brokers = client.get("/v1/trading/brokers")
        orders = client.get("/v1/trading/orders")

    assert brokers.status_code == 200
    capability = brokers.json()["brokers"][0]
    assert capability["broker_id"] == "paper_simulator"
    assert capability["execution_mode"] == "PAPER"
    assert capability["supports_stop_loss"] is True
    assert orders.status_code == 200
    assert orders.json()["orders"] == []


def test_trading_order_contract_requires_a_nullable_stop_loss_key(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("TRADING_STATE_BACKEND", "memory")
    with TestClient(create_app()) as client:
        response = client.post("/v1/trading/orders", json={})

    assert response.status_code == 422
    assert any(item["loc"][-1] == "stop_loss_price" for item in response.json()["detail"])
