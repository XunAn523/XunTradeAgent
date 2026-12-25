from __future__ import annotations

import pytest

from fastapi.testclient import TestClient

from apps.api.src.main import create_app


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("CATALOG_BACKEND", "seeded")
    monkeypatch.setenv("WATCHLIST_BACKEND", "memory")
    monkeypatch.setenv("AGENT_RUN_BACKEND", "memory")
    with TestClient(create_app()) as test_client:
        yield test_client


def test_watchlist_cache_read_does_not_queue_another_collection(client: TestClient, monkeypatch) -> None:
    calls = []

    async def enqueue():
        calls.append(True)

    monkeypatch.setattr(client.app.state.market_services.collector, "request_watchlist_quotes", enqueue)
    assert client.get("/v1/watchlist/items?cache_only=true").status_code == 200
    assert calls == []
    assert client.get("/v1/watchlist/items").status_code == 200
    assert calls == [True]


def test_cold_cache_followups_do_not_repeat_dispatch(client: TestClient, monkeypatch) -> None:
    from unittest.mock import AsyncMock

    collector = client.app.state.market_services.collector
    for path, method, extra in [
        ("order-book", "request_order_book", {"cache_only": "true"}),
        ("trade-tape", "request_trade_tape", {"cache_only": "true"}),
        ("bars", "request_bars", {"cache_policy": "CACHE_ONLY", "timeframe": "1d"}),
    ]:
        enqueue = AsyncMock()
        monkeypatch.setattr(collector, method, enqueue)
        params = {"provider_id": "tencent_cn_public", "instrument_id": "EQUITY:CN.SSE:600519"}
        if path == "bars":
            params["timeframe"] = "1d"
        assert client.get("/v1/market/" + path, params=params).status_code == 202
        assert client.get("/v1/market/" + path, params={**params, **extra}).status_code == 202
        enqueue.assert_awaited_once()


def test_market_catalog_api_does_not_expose_provider_private_parameters(client: TestClient) -> None:
    response = client.get(
        "/v1/market/instruments",
        params={"provider_id": "eastmoney_public", "query": "600519"},
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["instruments"][0]["instrument_id"] == "EQUITY:CN.SSE:600519"
    assert "secid" not in response.text
    assert "klt" not in response.text


def test_public_market_providers_declare_order_book_capability(client: TestClient) -> None:
    response = client.get("/v1/market/providers")

    assert response.status_code == 200
    providers = {
        provider["provider_id"]: provider
        for provider in response.json()["providers"]
    }
    for provider_id in ("eastmoney_public", "tencent_us_public", "sina_public"):
        assert "ORDER_BOOK" in providers[provider_id]["supported_data_kinds"]
    assert "TICK" in providers["eastmoney_public"]["supported_data_kinds"]


def test_order_book_read_enqueues_collection_without_fetching_in_the_http_request(
    client: TestClient,
) -> None:
    scheduled: list[tuple[str, str]] = []

    async def enqueue(provider_id: str, instrument_id: str) -> None:
        scheduled.append((provider_id, instrument_id))

    client.app.state.market_services.collector.request_order_book = enqueue
    response = client.get(
        "/v1/market/order-book",
        params={
            "provider_id": "eastmoney_public",
            "instrument_id": "EQUITY:CN.SSE:600519",
        },
    )

    assert response.status_code == 202
    assert response.json()["state"] == "PENDING"
    assert scheduled == [("eastmoney_public", "EQUITY:CN.SSE:600519")]


def test_market_bars_accepts_the_full_bounded_history_window(client: TestClient) -> None:
    scheduled: list[int] = []

    async def enqueue(query, *, priority) -> None:  # type: ignore[no-untyped-def]
        scheduled.append(query.limit)

    client.app.state.market_services.collector.request_bars = enqueue
    response = client.get(
        "/v1/market/bars",
        params={
            "provider_id": "eastmoney_public",
            "instrument_id": "EQUITY:CN.SSE:600519",
            "timeframe": "1d",
            "limit": 50_000,
        },
    )

    assert response.status_code == 202
    assert scheduled and set(scheduled) == {50_000}


def test_trade_tape_read_enqueues_bounded_collection_without_fetching_in_the_http_request(
    client: TestClient,
) -> None:
    scheduled: list[tuple[str, str, int]] = []

    async def enqueue(provider_id: str, instrument_id: str, limit: int) -> None:
        scheduled.append((provider_id, instrument_id, limit))

    client.app.state.market_services.collector.request_trade_tape = enqueue
    response = client.get(
        "/v1/market/trade-tape",
        params={
            "provider_id": "eastmoney_public",
            "instrument_id": "EQUITY:CN.SSE:600519",
            "limit": 60,
        },
    )

    assert response.status_code == 202
    assert response.json()["state"] == "PENDING"
    assert scheduled == [("eastmoney_public", "EQUITY:CN.SSE:600519", 60)]


def test_market_api_allows_local_vite_origin_only(client: TestClient) -> None:
    response = client.options(
        "/v1/market/providers",
        headers={
            "Origin": "http://127.0.0.1:5173",
            "Access-Control-Request-Method": "GET",
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "http://127.0.0.1:5173"


def test_watchlist_api_persists_membership_for_the_running_backend(client: TestClient) -> None:
    async def no_quotes(*_: object) -> dict[tuple[str, str], dict[str, str | None]]:
        return {}

    # Keep this contract test independent from the public quote endpoint.
    client.app.state.market_services.watchlist._load_quotes = no_quotes
    initial = client.get("/v1/watchlist/items")
    assert initial.status_code == 200
    assert len(initial.json()["items"]) == 2

    removed = client.delete("/v1/watchlist/items/EQUITY%3ACN.SSE%3A600519")
    assert removed.status_code == 200
    assert len(removed.json()["items"]) == 1

    restored = client.post(
        "/v1/watchlist/items",
        json={
            "instrument_id": "EQUITY:CN.SSE:600519",
            "provider_id": "eastmoney_public",
        },
    )

    assert restored.status_code == 200
    assert {item["instrument_id"] for item in restored.json()["items"]} == {
        "EQUITY:CN.SSE:600519",
        "EQUITY:CN.SZSE:000001",
    }


def test_watchlist_group_api_categorizes_without_deleting_membership(client: TestClient) -> None:
    async def no_quotes(*_: object) -> dict[tuple[str, str], dict[str, str | None]]:
        return {}

    client.app.state.market_services.watchlist._load_quotes = no_quotes
    created = client.post(
        "/v1/watchlist/groups",
        json={"name": "成长科技", "market_scope": "CN_A_SHARE"},
    )
    assert created.status_code == 200
    assert created.json()["group"]["asset_class"] == "EQUITY"
    assert created.json()["group"]["market_scope"] == "CN_A_SHARE"
    group_id = created.json()["group"]["group_id"]

    categorized = client.patch(
        "/v1/watchlist/items/EQUITY%3ACN.SSE%3A600519",
        json={"group_id": group_id},
    )
    assert categorized.status_code == 200
    assert categorized.json()["items"][0]["group_id"] == group_id

    renamed = client.patch(f"/v1/watchlist/groups/{group_id}", json={"name": "核心观察"})
    assert renamed.status_code == 200
    assert renamed.json()["group"]["name"] == "核心观察"

    deleted = client.delete(f"/v1/watchlist/groups/{group_id}")
    assert deleted.status_code == 200
    items = client.get("/v1/watchlist/items")

    assert items.status_code == 200
    assert items.json()["items"][0]["group_id"] is None


def test_watchlist_group_rejects_us_equity_in_an_a_share_board(client: TestClient) -> None:
    async def no_quotes(*_: object) -> dict[tuple[str, str], dict[str, str | None]]:
        return {}

    client.app.state.market_services.watchlist._load_quotes = no_quotes
    searched = client.get(
        "/v1/market/instruments",
        params={"provider_id": "tencent_us_public", "query": "NVDA"},
    )
    assert searched.status_code == 200
    assert searched.json()["instruments"][0]["venue_id"] == "US.NASDAQ"

    added = client.post(
        "/v1/watchlist/items",
        json={
            "instrument_id": "EQUITY:US.NASDAQ:NVDA",
            "provider_id": "tencent_us_public",
        },
    )
    assert added.status_code == 200

    created = client.post(
        "/v1/watchlist/groups",
        json={"name": "A 股观察", "market_scope": "CN_A_SHARE"},
    )
    group_id = created.json()["group"]["group_id"]
    mismatch = client.patch(
        "/v1/watchlist/items/EQUITY%3AUS.NASDAQ%3ANVDA",
        json={"group_id": group_id},
    )

    assert mismatch.status_code == 422
    assert mismatch.json()["error"]["code"] == "WATCHLIST_GROUP_MARKET_SCOPE_MISMATCH"
