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
