from __future__ import annotations

from fastapi.testclient import TestClient

from apps.api.src.main import create_app


def _source() -> str:
    return '''from xuntradeagent.strategy import Strategy, Scope, Rules, Portfolio, OrderTemplate, Routing

strategy = Strategy(
    schema_version="python_strategy.v1",
    name="test user-authored strategy",
    scope=Scope(
        instrument_ids=["EQUITY:SSE:600519"],
        asset_class="EQUITY",
        timeframe="1d",
        trigger="ON_CLOSED_BAR",
        data_profile_id="development-profile",
    ),
    inputs={"ema_fast": 6, "ema_slow": 20},
    rules=Rules(
        entry_long=lambda ctx: ctx.close > ctx.ema(20),
        exit_long=lambda ctx: ctx.close < ctx.ema(20),
        entry_short=False,
        exit_short=False,
    ),
    portfolio=Portfolio(target_exposure=0.2, allow_short=False),
    order_template=OrderTemplate(
        order_type="MARKET", time_in_force="DAY", stop_loss_price=None, take_profit_price=None,
    ),
    routing=Routing(execution_scope="RESEARCH", connection_id=None, account_binding_id=None),
)
'''


def test_user_strategy_authoring_publishes_an_immutable_revision(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    monkeypatch.setenv("MVP_RESEARCH_BACKEND", "memory")
    monkeypatch.setenv("STRATEGY_STATE_BACKEND", "memory")
    monkeypatch.setenv("TRADING_STATE_BACKEND", "memory")
    with TestClient(create_app()) as client:
        created = client.post("/v1/user-strategies", json={"name": "My Python Strategy"})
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
        assert result["draft"]["source_format"] == "PYTHON"
        assert result["revisions"][0]["source_format"] == "PYTHON"
        assert result["revisions"][0]["compiler_id"] == "python_strategy_compiler"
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


def test_python_source_is_statically_rejected_without_execution(monkeypatch) -> None:
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    with TestClient(create_app()) as client:
        response = client.post(
            "/v1/user-strategies/validate-source",
            json={"source_text": "import os\nos.system('must-not-run')\n"},
        )

    assert response.status_code == 200
    validation = response.json()["validation"]
    assert validation["valid"] is False
    assert any("only imports" in item["message"] for item in validation["errors"])
