"""Opt-in UI checks for scoped A/PA reviews, using static assets and mocked APIs only."""
import json
import os
from urllib.parse import urlsplit

import pytest


pytestmark = pytest.mark.browser
RUN_ID = "b5916d58-d620-4457-beee-0123456789ab"


@pytest.fixture(scope="module")
def preview():
    url = os.getenv("XUNTRADE_VIEWPORT_TEST_URL")
    if not url:
        pytest.skip("Set XUNTRADE_VIEWPORT_TEST_URL to the local Paper preview")
    origin = urlsplit(url)
    assert origin.scheme == "http" and origin.hostname in {"127.0.0.1", "localhost", "::1"}
    assert origin.path in {"", "/"} and not (origin.username or origin.password or origin.query or origin.fragment)
    pw = pytest.importorskip("playwright.sync_api")
    with pw.sync_playwright() as playwright:
        browser = playwright.chromium.launch(
            channel=os.getenv("XUNTRADE_BROWSER_CHANNEL", "msedge"),
            ignore_default_args=["--hide-scrollbars"],
        )
        yield browser, url.rstrip("/"), pw.expect
        browser.close()


@pytest.mark.parametrize(("flow", "width"), [("A", 1366), ("PA", 320)])
def test_overview_to_scoped_review(preview, flow, width):
    browser, origin, expect = preview
    page = browser.new_page(
        locale="zh-CN", viewport={"width": width, "height": 768},
        reduced_motion="reduce", service_workers="block",
    )
    page.set_default_timeout(10000)
    requests, errors = [], []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    headers = {
        "Access-Control-Allow-Origin": "*", "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, X-Chat-Browser, X-Request-ID",
    }
    other = "A" if flow == "PA" else "PA"
    overview = {
        "environment": "PAPER", "live_supported": False,
        "knowledge": {"ready": True, "revision": "mock", "chunks": 3},
        "flows": [
            {"flow": flow, "enabled": True, "run_id": RUN_ID, "state": "WAITING", "stage": "DATA_CHECK",
             "reason": "DATA_RANGE_DELIVERY_REQUIRED", "next_step": "检查行情交付", "updated_at": None},
            {"flow": other, "enabled": True, "run_id": None, "state": "NO_RUN", "stage": "",
             "reason": None, "next_step": "选择标的", "updated_at": None},
        ],
    }

    if flow == "PA":
        overview["flows"][0].update(state="STOPPED", reason="PA_NO_TRADE",
                                    stage="RECONCILIATION", next_step="核对本轮对账")

    def intercept(route):
        req = route.request
        path = urlsplit(req.url).path.rstrip("/")
        if req.method == "OPTIONS":
            route.fulfill(status=204, headers=headers)
        elif req.method == "GET" and path.endswith("/v1/quant-workflows/overview"):
            route.fulfill(headers=headers, json=overview)
        elif req.method == "GET" and path.endswith("/v1/workspace/overview"):
            route.fulfill(headers=headers, json={"overview": {"updated_at": "2026-01-01T00:00:00Z"}})
        elif req.method == "GET" and path.endswith("/v1/chat/threads"):
            route.fulfill(headers=headers, json={"items": [], "folders": [], "model": "test-model"})
        elif req.method == "POST" and path.endswith("/v1/chat/ask"):
            requests.append(req.post_data_json)
            events = [
                {"type": "start", "thread": "test-thread", "id": str(len(requests))},
                {"type": "done", "answer": "模拟回答", "state": "completed"},
            ]
            route.fulfill(headers=headers, content_type="application/x-ndjson",
                          body="".join(json.dumps(event) + "\n" for event in events))
        elif (req.method == "GET" and req.url.startswith(origin + "/")
              and req.resource_type in {"document", "script", "stylesheet", "font", "image"}):
            route.continue_()
        else:
            route.abort()

    page.route("**/*", intercept)
    try:
        page.goto(origin + "/workspace")
        summary = page.locator(".workspace-flows summary")
        expect(summary).to_contain_text("尚无运行")
        summary.click()
        expect(page.locator(".workspace-flows")).to_contain_text("检查行情交付" if flow == "A" else "本轮观望")
        expect(page.get_by_role("link", name=f"问答复盘 · {other}")).to_have_count(0)
        page.get_by_role("link", name=f"问答复盘 · {flow}", exact=True).click()
        tool = page.get_by_label("选择工具", exact=True)
        run = page.get_by_label("运行 UUID", exact=True)
        composer = page.get_by_label("输入问题", exact=True)
        send = page.get_by_role("button", name="发送问题", exact=True)
        expect(tool).to_have_value("memory")
        expect(page.get_by_label("复盘流程", exact=True)).to_have_value(flow)
        expect(run).to_have_value(RUN_ID)
        expect(page.locator("output.chat-model")).to_have_text("test-model")
        expect(composer).to_have_value("")
        assert page.evaluate("""() => ['html','main','.chat-main','.chat-editor','.chat-review'].every(
            s => {const el = document.querySelector(s); return el.scrollWidth <= el.clientWidth + 1;})""")
        composer.fill("为何等待？")
        run.fill("not-a-run")
        expect(send).to_be_disabled()
        composer.press("Enter")
        run.fill(RUN_ID)
        expect(send).to_be_enabled()
        assert not requests
        send.click()
        expect(page.locator(".chat-answer")).to_have_text("模拟回答")
        assert requests == [{"thread_id": None, "question": "为何等待？", "engine": "openai",
                             "tool": "memory", "flow": flow, "run_id": RUN_ID}]
        tool.select_option("knowledge")
        expect(run).to_have_count(0)
        composer.fill("什么是报价？")
        send.click()
        expect(page.locator(".chat-answer")).to_have_count(2)
        assert len(requests) == 2
        assert requests[1]["tool"] == "knowledge" and "flow" not in requests[1] and "run_id" not in requests[1]
        symbol = page.get_by_label("指定标的", exact=True)
        symbol.fill("600519")
        tool.select_option("memory")
        tool.select_option("auto")
        expect(symbol).to_have_value("")
        assert not errors
    finally:
        page.close()
