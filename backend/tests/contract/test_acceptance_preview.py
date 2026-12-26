from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from scripts import acceptance_preview as preview


API = "/v1/quant-workflows/acceptance"


@pytest.fixture
def site(tmp_path, monkeypatch):
    (tmp_path / "index.html").write_text("<html><head></head><body></body></html>", encoding="utf-8")
    assets = tmp_path / "assets"
    assets.mkdir()
    for name in ("app-A_b.js", "app-A_b.css", ".env", "main.js.map", "extra.html"):
        (assets / name).write_text("fixture", encoding="utf-8")
    (tmp_path / "private.js").write_text("not public", encoding="utf-8")
    monkeypatch.setattr(preview, "DIST", tmp_path)
    reader = Mock(return_value={"state": "WAIT"})
    monkeypatch.setattr("apps.api.src.acceptance_center.snapshot", reader)
    with TestClient(preview.app, base_url="http://127.0.0.1:5198", client=("127.0.0.1", 51425),
                    follow_redirects=False) as client:
        yield client, reader


def test_only_preview_and_local_snapshot(site):
    client, reader = site
    assert client.get("/").headers["location"] == "/acceptance"
    page = client.get("/acceptance")
    assert page.status_code == 200 and page.text.count(preview.MARKER) == 1
    assert page.headers["cache-control"] == "no-store"
    assert preview.MARKER not in (preview.DIST / "index.html").read_text(encoding="utf-8")
    for name in ("app-A_b.js", "app-A_b.css"):
        assert client.get("/assets/" + name).text == "fixture"
    assert client.get("/favicon.ico").status_code == 204
    reader.assert_not_called()
    assert client.get(API, headers={"Origin": "https://outside.invalid"}).status_code == 403
    assert client.get(API, headers={"X-Forwarded-Host": "outside.invalid"}).status_code == 403
    result = client.get(API, headers={"Origin": "http://127.0.0.1:5198"})
    assert result.json() == {"state": "WAIT"} and result.headers["cache-control"] == "no-store"
    assert "access-control-allow-origin" not in result.headers
    reader.assert_called_once_with()


def test_no_host_rebinding_writes_or_arbitrary_files(site):
    client, reader = site
    for path in (API, "/acceptance", "/assets/app-A_b.js"):
        assert client.get(path, headers={"Host": "outside.invalid"}).status_code == 400
    for method in ("POST", "DELETE", "PUT", "PATCH", "OPTIONS"):
        assert client.request(method, API).status_code == 405
    for path in ("/docs", "/redoc", "/openapi.json", "/index.html", "/v1/runtime", API + "/",
                 "/assets/.env", "/assets/main.js.map", "/assets/extra.html",
                 "/assets/%2e%2e%2fprivate.js", "/assets/%2e%2e%5cprivate.js", "/assets/C%3Aprivate.js"):
        assert client.get(path).status_code == 404, path
    reader.assert_not_called()


def test_bind_only_to_fixed_loopback(monkeypatch):
    run = Mock()
    monkeypatch.setattr("uvicorn.run", run)
    preview.main()
    run.assert_called_once_with(preview.app, host="127.0.0.1", port=5198, proxy_headers=False, access_log=False)
