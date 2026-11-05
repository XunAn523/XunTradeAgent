"""Real cross-origin editor acceptance against an isolated PostgreSQL database."""
from __future__ import annotations

import json
import asyncio
from dataclasses import replace
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time
from urllib.parse import urlparse
from urllib.request import ProxyHandler, build_opener
from uuid import uuid4

import pytest

from apps.api.tests.test_user_strategy_authoring_api import _source


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _wait_ready(url: str, process: subprocess.Popen) -> None:
    client = build_opener(ProxyHandler({}))
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError(f"Acceptance service exited with {process.returncode}")
        try:
            with client.open(url, timeout=1) as response:
                if response.status == 200:
                    return
        except (OSError, TimeoutError):
            time.sleep(0.1)
    raise AssertionError("Acceptance service did not become ready")


def _stop(process: subprocess.Popen | None) -> None:
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


async def _evaluation_snapshot(database_url: str, directory: Path) -> dict:
    from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
    from platforms.data_hub.application.snapshot_service import DatasetSnapshotService, SnapshotRequest
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    bars = AnalysisInputGateway._builtin_replay_bars("EQUITY:CN.SSE:600519", CanonicalTimeframe.D1, 60)
    bars = tuple(replace(bar, source=replace(bar.source, provider_id="eastmoney_public")) for bar in bars)
    service = DatasetSnapshotService(database_url=database_url, artifact_store=FilesystemArtifactStore(directory),
        query_bars=SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=bars))), history_reader=None)
    try:
        return await service.create(SnapshotRequest("eastmoney_public", bars[0].instrument_id, CanonicalTimeframe.D1,
            min_bars=40, max_bars=60), idempotency_key="browser-evaluation:" + uuid4().hex)
    finally:
        await service.close()


@pytest.mark.integration
@pytest.mark.browser
def test_browser_strategy_save_survives_api_restart() -> None:
    database_url = os.getenv("XUNTRADE_TEST_DATABASE_URL", "")
    if not database_url:
        pytest.skip("Set XUNTRADE_TEST_DATABASE_URL to an isolated xuntradeagent_test_* database")
    parsed = urlparse(database_url)
    if parsed.hostname not in {"localhost", "127.0.0.1"} or not parsed.path.startswith("/xuntradeagent_test_"):
        pytest.fail("Browser acceptance requires a loopback xuntradeagent_test_* database")
    playwright = pytest.importorskip("playwright.sync_api")
    backend = Path(__file__).resolve().parents[2]
    frontend = backend.parent / "frontend"
    vite = frontend / "node_modules/vite/bin/vite.js"
    if not vite.exists():
        pytest.fail("Install frontend dependencies before browser acceptance")
    node = shutil.which("node")
    assert node, "Node.js is required for browser acceptance"
    runtime = backend / "var/validation/s01"
    runtime.mkdir(parents=True, exist_ok=True)
    snapshot = asyncio.run(_evaluation_snapshot(database_url, runtime / "artifacts"))
    api_port = _free_port()
    frontend_port = int(os.getenv("XUNTRADE_BROWSER_PORT", "0")) or _free_port()
    api_url = f"http://127.0.0.1:{api_port}"
    origins = [f"http://127.0.0.1:{frontend_port}", f"http://localhost:{frontend_port}"]
    environment = {
        **os.environ,
        "CATALOG_BACKEND": "seeded", "WATCHLIST_BACKEND": "memory",
        "MARKET_CACHE_BACKEND": "memory", "MARKET_FACT_STORE": "disabled",
        "MARKET_INGESTION_BACKEND": "disabled", "AGENT_RUN_BACKEND": "memory",
        "AGENT_ANALYSIS_ENGINE": "deterministic", "AGENT_LLM_PROVIDERS_JSON": "[]",
        "TRADING_STATE_BACKEND": "memory", "MVP_RESEARCH_BACKEND": "memory",
        "STRATEGY_STATE_BACKEND": "postgres", "DATABASE_URL": database_url,
        "ARTIFACT_STORE": "filesystem", "ARTIFACT_LOCAL_DIR": str(runtime / "artifacts"),
        "AGENT_AUDIT_DIR": str(runtime / "audit"),
        "CORS_ALLOWED_ORIGINS": "" if frontend_port == 5173 else ",".join(origins),
        "VITE_API_BASE_URL": api_url,
    }
    flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    api = web = None
    observations = []
    with (runtime / "api.log").open("w", encoding="utf-8") as api_log, (runtime / "vite.log").open("w", encoding="utf-8") as web_log:
        def start_api() -> subprocess.Popen:
            process = subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "apps.api.src.main:app", "--host", "127.0.0.1", "--port", str(api_port)],
                cwd=backend, env=environment, stdout=api_log, stderr=subprocess.STDOUT,
                creationflags=flags,
            )
            _wait_ready(api_url + "/healthz", process)
            return process
        try:
            api = start_api()
            web = subprocess.Popen(
                [node, str(vite), "--host", "127.0.0.1", "--port", str(frontend_port), "--strictPort"],
                cwd=frontend, env=environment, stdout=web_log, stderr=subprocess.STDOUT,
                creationflags=flags,
            )
            _wait_ready(origins[0], web)
            with playwright.sync_playwright() as runtime_browser:
                browser = runtime_browser.chromium.launch(channel=os.getenv("XUNTRADE_BROWSER_CHANNEL", "msedge"), headless=True)
                try:
                    for origin in origins:
                        page = browser.new_page()
                        page.goto(origin + "/strategies")
                        name = "S01 acceptance " + uuid4().hex[:10]
                        page.get_by_placeholder("例如：沪深 300 趋势跟随").fill(name)
                        page.get_by_role("button", name="新建空白策略").click()
                        editor = page.get_by_role("textbox", name="Python 策略代码")
                        playwright.expect(editor).to_be_visible()
                        source = (_source().replace("EQUITY:SSE:600519", "EQUITY:CN.SSE:600519")
                                  .replace("development-profile", snapshot["provenance"]["data_use"]["data_profile_id"])) + "\n# first browser save\n"
                        editor.fill(source)
                        page.get_by_role("button", name="保存", exact=True).click()
                        playwright.expect(page.get_by_text("草稿已保存；修改后需要重新校验。", exact=True)).to_be_visible()
                        source += "# second browser save\n"
                        editor.fill(source)
                        page.get_by_role("button", name="保存", exact=True).click()
                        playwright.expect(page.get_by_text("草稿已保存；修改后需要重新校验。", exact=True)).to_be_visible()
                        page.reload()
                        page.get_by_role("button").filter(has=page.get_by_text(name, exact=True)).click()
                        playwright.expect(editor).to_have_value(source)

                        # A failed save must retain edits and must not mutate the durable draft.
                        page.route("**/v1/user-strategies/*/draft", lambda route: route.abort())
                        unsaved = source + "# network failure retains this edit\n"
                        editor.fill(unsaved)
                        page.get_by_role("button", name="保存", exact=True).click()
                        playwright.expect(page.get_by_text("无法连接策略编排 API，请确认后端已经启动。", exact=True)).to_be_visible()
                        playwright.expect(editor).to_have_value(unsaved)
                        page.unroute("**/v1/user-strategies/*/draft")
                        page.reload()
                        page.get_by_role("button").filter(has=page.get_by_text(name, exact=True)).click()
                        playwright.expect(editor).to_have_value(source)

                        # Invalid Python remains a saveable draft and is rejected by validation.
                        editor.fill("strategy = (\n")
                        page.get_by_role("button", name="校验", exact=True).click()
                        playwright.expect(page.get_by_text("Python 策略校验未通过：", exact=False)).to_be_visible()
                        editor.fill(source)
                        page.get_by_role("button", name="校验", exact=True).click()
                        playwright.expect(page.get_by_text("Python 策略校验通过：可发布为不可变版本。", exact=True)).to_be_visible()
                        page.get_by_role("button", name="发布版本", exact=True).click()
                        playwright.expect(page.get_by_text("已发布 revision 1；历史发布版本不可改写。", exact=True)).to_be_visible()

                        _stop(api)
                        api = start_api()
                        page.reload()
                        page.get_by_role("button").filter(has=page.get_by_text(name, exact=True)).click()
                        playwright.expect(editor).to_have_value(source)
                        page.get_by_role("textbox", name="评估快照 ID", exact=True).fill(snapshot["snapshot_id"])
                        page.get_by_role("button", name="运行研究评估", exact=True).click()
                        playwright.expect(page.get_by_text("评估状态：SUCCEEDED", exact=False)).to_be_visible()
                        playwright.expect(page.get_by_text("目标敞口：20.00%", exact=False)).to_be_visible()
                        page.get_by_role("button", name="读取运行记录", exact=True).click()
                        playwright.expect(page.get_by_text("评估状态：SUCCEEDED", exact=False)).to_be_visible()
                        evaluation_id = page.get_by_role("textbox", name="历史评估运行 ID", exact=True).input_value()
                        _stop(api)
                        api = start_api()
                        page.reload()
                        page.get_by_role("button").filter(has=page.get_by_text(name, exact=True)).click()
                        page.get_by_role("textbox", name="历史评估运行 ID", exact=True).fill(evaluation_id)
                        page.get_by_role("button", name="读取运行记录", exact=True).click()
                        playwright.expect(page.get_by_text("目标敞口：20.00%", exact=False)).to_be_visible()
                        page.screenshot(path=str(runtime / (urlparse(origin).hostname + ".png")), full_page=True)
                        observations.append({"origin": origin, "save_twice": True, "invalid_draft": True, "network_failure_retains_edit": True, "published_revision": 1, "api_restart_persistence": True})
                        page.goto(origin + "/factors")
                        playwright.expect(page.get_by_text("来源允许研究计算与回测；Paper 和订单权限单独校验。正式评价还需通过快照、日历与分段预检。", exact=True)).to_be_visible()
                        page.goto(origin + "/terminal")
                        playwright.expect(page.get_by_role("button", name="BUY", exact=True)).to_be_disabled()
                        playwright.expect(page.get_by_role("button", name="SELL", exact=True)).to_be_disabled()
                        page.close()
                finally:
                    browser.close()
            (runtime / "browser-results.json").write_text(json.dumps(observations, indent=2), encoding="utf-8")
        finally:
            _stop(web)
            _stop(api)
