from __future__ import annotations

from fastapi.testclient import TestClient

from apps.api.src.main import app


def test_market_catalog_api_does_not_expose_provider_private_parameters() -> None:
    with TestClient(app) as client:
        response = client.get(
            "/v1/market/instruments",
            params={"provider_id": "eastmoney_public", "query": "600519"},
        )

    assert response.status_code == 200
    payload = response.json()
    assert payload["instruments"][0]["instrument_id"] == "EQUITY:CN.SSE:600519"
    assert "secid" not in response.text
    assert "klt" not in response.text


def test_market_api_allows_local_vite_origin_only() -> None:
    with TestClient(app) as client:
        response = client.options(
            "/v1/market/providers",
            headers={
                "Origin": "http://127.0.0.1:5173",
                "Access-Control-Request-Method": "GET",
            },
        )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "http://127.0.0.1:5173"


def test_watchlist_api_persists_membership_for_the_running_backend() -> None:
    async def no_quotes(*_: object) -> dict[tuple[str, str], dict[str, str | None]]:
        return {}

    with TestClient(app) as client:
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
