"""Opt-in local chat UI checks. The browser never contacts a model or a chat API."""
import json
import os
from urllib.parse import urlsplit

import pytest


pytestmark = pytest.mark.browser
QUESTION = "成交 Tick 和报价 Tick 有什么区别？"
MODEL = "mock-knowledge-test-model"
ANSWER = "成交 Tick 记录实际成交，报价 Tick 记录买卖报价。"
SOURCE = {
    "tool": "knowledge", "label": "知识库", "source": "成交与报价",
    "status": "ok", "path": "/market", "checked": "2026-01-01T00:00:00+00:00",
    "summary": "研究手册 · 成交与报价 [ticks@test]\n不能用报价推算逐笔成交。",
}


@pytest.fixture(scope="module")
def frontend():
    url = os.getenv("XUNTRADE_VIEWPORT_TEST_URL")
    if not url:
        pytest.skip("Set XUNTRADE_VIEWPORT_TEST_URL to a local Paper frontend")
    origin = urlsplit(url)
    assert origin.scheme == "http" and origin.hostname in {"127.0.0.1", "localhost", "::1"}
    assert not (origin.username or origin.password or origin.query or origin.fragment)
    assert origin.path in {"", "/"}
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(
            channel=os.getenv("XUNTRADE_BROWSER_CHANNEL", "msedge"),
            ignore_default_args=["--hide-scrollbars"],
        )
        yield browser, url.rstrip("/"), playwright.expect
        browser.close()


def assert_fits(page):
    overflow = page.evaluate("""async () => {
        await document.fonts.ready;
        await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
        const selectors = ['html', 'main.app-main', '.chat-page', '.chat-main', '.chat-welcome',
                           '.chat-editor', '.chat-controls', '.chat-log', '.chat-source'];
        return selectors.filter(selector => {
            const el = document.querySelector(selector);
            return el && el.scrollWidth > el.clientWidth + 1;
        });
    }""")
    assert not overflow, f"Horizontal overflow in {overflow}"


@pytest.mark.parametrize(("width", "height"), [(1366, 768), (320, 740)])
def test_chat_model_gate_and_knowledge_citation(frontend, width, height):
    browser, origin, expect = frontend
    page = browser.new_page(
        viewport={"width": width, "height": height}, locale="zh-CN",
        reduced_motion="reduce", service_workers="block",
    )
    page.set_default_timeout(10000)
    errors, requests = [], []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    model = None
    headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, X-Chat-Browser, X-Request-ID",
        "Cache-Control": "no-store",
    }

    def intercept(route):
        req = route.request
        url = urlsplit(req.url)
        path = url.path.rstrip("/")
        if req.method == "OPTIONS" and "/v1/chat/" in path:
            route.fulfill(status=204, headers=headers)
        elif req.method == "GET" and path.endswith("/v1/chat/threads"):
            route.fulfill(headers=headers, json={"items": [], "folders": [], "model": model})
        elif req.method == "POST" and path.endswith("/v1/chat/ask"):
            requests.append(req.post_data_json)
            events = [
                {"type": "start", "thread": "mock-thread", "id": "mock-turn"},
                {"type": "tool", "label": "知识库"},
                {"type": "source", "source": SOURCE},
                {"type": "text", "text": ANSWER},
                {"type": "done", "answer": ANSWER, "state": "completed"},
            ]
            route.fulfill(
                headers=headers, content_type="application/x-ndjson",
                body="".join(json.dumps(event, ensure_ascii=False) + "\n" for event in events),
            )
        elif (req.method == "GET" and req.url.startswith(origin + "/")
              and req.resource_type in {"document", "script", "stylesheet", "image", "font"}):
            route.continue_()
        else:
            route.abort()

    # Register before navigation. Only the preview's static assets can reach the network.
    page.route("**/*", intercept)
    try:
        page.goto(origin + "/chat")
        composer = page.get_by_label("输入问题", exact=True)
        send = page.get_by_role("button", name="发送问题", exact=True)
        status = page.locator("output.chat-model")
        tool = page.get_by_label("选择工具", exact=True)
        expect(status).to_have_text("未配置模型")
        expect(page.locator(".chat-model-help")).to_contain_text("backend/.env.chat")
        expect(page.locator("#chat-notice")).to_contain_text("费用")
        expect(page.locator("select[aria-label='问答模型']")).to_have_count(0)
        expect(tool).to_have_value("auto")
        composer.fill("未配置时保留草稿")
        expect(send).to_be_disabled()
        send.evaluate("button => button.click()")
        composer.press("Enter")
        assert_fits(page)
        expect(composer).to_have_value("未配置时保留草稿")
        assert not requests

        model = MODEL
        page.get_by_role("button", name="重新读取", exact=True).click()
        expect(status).to_have_text(MODEL)
        expect(send).to_be_enabled()
        page.get_by_role("button", name=QUESTION, exact=True).click()
        expect(composer).to_have_value(QUESTION)
        expect(tool).to_have_value("knowledge")
        expect(tool.locator("option:checked")).to_have_text("知识库")
        assert_fits(page)
        assert not requests

        send.click()
        expect(page.locator(".chat-answer")).to_have_text(ANSWER)
        card = page.locator(".chat-source")
        expect(card.locator("summary")).to_contain_text("知识库")
        expect(card.locator("summary")).to_contain_text(SOURCE["source"])
        card.locator("summary").click()
        expect(card.locator("p")).to_be_visible()
        expect(card.locator("p")).to_have_text(SOURCE["summary"])
        expect(card.locator("a")).to_have_attribute("href", SOURCE["path"])
        assert_fits(page)
        assert requests == [{
            "thread_id": None, "question": QUESTION, "tool": "knowledge",
            "engine": "openai", "symbol": "",
        }]
        assert not errors
    finally:
        page.close()
