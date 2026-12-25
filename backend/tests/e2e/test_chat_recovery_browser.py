"""Opt-in chat recovery checks. Only static files from the local preview reach the network."""
import json
import os
from urllib.parse import urlsplit

import pytest


pytestmark = pytest.mark.browser
THREAD = "ed6e331c-d8b8-41d2-b319-dd67bbbecefa"
NEW_THREAD = "93d02bff-9ee4-4a25-91c9-6ad4446ffc86"
TITLE = "测试历史会话"


@pytest.fixture(scope="module")
def preview():
    url = os.getenv("XUNTRADE_VIEWPORT_TEST_URL")
    if not url:
        pytest.skip("Set XUNTRADE_VIEWPORT_TEST_URL to a local Paper frontend")
    origin = urlsplit(url)
    assert origin.scheme == "http" and origin.hostname in {"localhost", "127.0.0.1", "::1"}
    assert origin.path in {"", "/"} and not (origin.username or origin.password or origin.query or origin.fragment)
    pw = pytest.importorskip("playwright.sync_api")
    with pw.sync_playwright() as playwright:
        browser = playwright.chromium.launch(
            channel=os.getenv("XUNTRADE_BROWSER_CHANNEL", "msedge"),
            ignore_default_args=["--hide-scrollbars"],
        )
        yield browser, url.rstrip("/"), pw.expect
        browser.close()


@pytest.mark.parametrize("width", [1366, 320])
def test_failed_history_and_answer_preserve_drafts(preview, width):
    browser, origin, expect = preview
    page = browser.new_page(
        locale="zh-CN", reduced_motion="reduce", viewport={"width": width, "height": 740}, service_workers="block",
    )
    page.set_default_timeout(10000)
    errors, asks, pending = [], [], []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, X-Chat-Browser, X-Request-ID",
        "Cache-Control": "no-store",
    }
    history_reads = 0

    def intercept(route):
        nonlocal history_reads
        req = route.request
        path, method = urlsplit(req.url).path.rstrip("/"), req.method
        if method == "OPTIONS":
            route.fulfill(status=204, headers=headers)
        elif method == "GET" and path == "/v1/chat/threads":
            thread = {"id": THREAD, "title": TITLE, "folder_id": None, "updated_at": "2026-01-01T12:00:00Z"}
            route.fulfill(headers=headers, json={"items": [thread], "folders": [], "model": "mock"})
        elif method == "GET" and path == "/v1/chat/threads/" + THREAD:
            history_reads += 1
            if history_reads != 2:
                route.fulfill(status=503, headers=headers, json={"detail": "模拟历史读取失败"})
                return
            sources = [
                {"tool": tool, "label": label, "source": "模拟来源", "status": "ok",
                 "path": "/chat", "summary": "历史引用 · " + label}
                for tool, label in [("context", "会话摘要"), ("recall", "长期记忆")]
            ]
            turn = {"id": "previous", "question": "上次的问题", "engine": "openai",
                    "state": "completed", "answer": "上次的回答", "sources": sources}
            route.fulfill(headers=headers, json={"items": [turn]})
        elif method == "POST" and path == "/v1/chat/ask":
            asks.append(req.post_data_json)
            if len(asks) == 1:
                # Keep the request open until the next question has been typed.
                pending.append(route)
                return
            events = [{"type": "start", "thread": asks[-1]["thread_id"] or NEW_THREAD, "id": f"turn-{len(asks)}"}]
            if len(asks) != 3:  # The third stream ends before its terminal event.
                events.append({"type": "done", "answer": f"模拟回答 {len(asks)}", "state": "completed"})
            route.fulfill(headers=headers, content_type="application/x-ndjson",
                          body="".join(json.dumps(event, ensure_ascii=False) + "\n" for event in events))
        elif path.startswith("/v1/"):
            errors.append(f"Unexpected API call {method} {path}")
            route.abort()
        elif (method == "GET" and req.url.startswith(origin + "/")
              and req.resource_type in {"document", "script", "stylesheet", "font", "image"}):
            route.continue_()
        else:
            route.abort()

    def button(name):
        return page.get_by_role("button", name=name, exact=True)

    def open_thread():
        if width < 850:
            button("历史会话").click()
        button(TITLE).click()

    def fits():
        assert page.evaluate("""() => ['html', '.chat-main', '.chat-history-error', '.chat-editor', '.chat-log']
            .every(selector => {
                const node = document.querySelector(selector);
                return !node || node.scrollWidth <= node.clientWidth + 1;
            })""")

    page.route("**/*", intercept)
    try:
        page.goto(origin + "/chat")
        expect(page.locator(".chat-model")).to_have_text("mock")
        open_thread()
        failure = page.locator(".chat-history-error")
        expect(failure).to_contain_text("已暂停发送")
        expect(page.locator(".chat-welcome")).to_have_count(0)
        editor = page.get_by_label("输入问题", exact=True)
        editor.fill("第一条问题")
        editor.press("Enter")
        expect(button("发送问题")).to_be_disabled()
        expect(button("管理记忆")).to_be_disabled()
        expect(editor).to_have_value("第一条问题")
        fits()
        assert not asks

        button("重试读取").click()
        expect(page.get_by_text("上次的回答", exact=True)).to_be_visible()
        expect(failure).to_have_count(0)
        expect(editor).to_have_value("第一条问题")
        for summary in page.locator(".chat-source summary").all():
            summary.click()
        memory_buttons = [button(name) for name in ("管理记忆", "查看会话摘要", "管理长期记忆")]
        for control in memory_buttons:
            expect(control).to_be_enabled()
        assert not asks
        with page.expect_request(lambda req: req.method == "POST" and req.url.endswith("/v1/chat/ask")):
            button("发送问题").click()
        expect(button("停止生成")).to_be_visible()
        for control in memory_buttons:
            expect(control).to_be_disabled()
        editor.fill("下一条未发送的草稿")
        assert asks[0]["thread_id"] == THREAD and asks[0]["question"] == "第一条问题"
        pending.pop().fulfill(status=503, headers=headers, json={"detail": "模拟问答失败"})
        expect(page.locator(".chat-error")).to_contain_text("模拟问答失败")
        expect(editor).to_have_value("下一条未发送的草稿")
        expect(button("重新填入问题")).to_be_disabled()
        for control in memory_buttons:
            expect(control).to_be_enabled()
        fits()

        button("发送问题").click()
        expect(page.get_by_text("模拟回答 2", exact=True)).to_be_visible()
        assert asks[1]["question"] == "下一条未发送的草稿"
        button("重新填入问题").click()
        expect(editor).to_have_value("第一条问题")
        expect(editor).to_be_focused()
        assert len(asks) == 2
        button("发送问题").click()
        expect(page.locator(".chat-error")).to_contain_text("连接中断")
        expect(editor).to_have_value("第一条问题")

        open_thread()
        expect(failure).to_be_visible()
        expect(editor).to_have_value("第一条问题")
        editor.fill("转到新会话的草稿")
        button("带草稿新建会话").click()
        expect(page.locator(".chat-welcome")).to_be_visible()
        expect(editor).to_have_value("转到新会话的草稿")
        assert len(asks) == 3
        button("发送问题").click()
        expect(page.get_by_text("模拟回答 4", exact=True)).to_be_visible()
        assert asks[3]["thread_id"] is None and asks[3]["question"] == "转到新会话的草稿"
        assert len(asks) == 4 and history_reads == 3
        assert not errors
    finally:
        page.close()
