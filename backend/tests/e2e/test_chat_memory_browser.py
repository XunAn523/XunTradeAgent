"""Opt-in Edge checks. All memory and thread requests stay in the test fixture."""
import os
from urllib.parse import parse_qs, urlsplit

import pytest


pytestmark = pytest.mark.browser
THREAD = "ed6e331c-d8b8-41d2-b319-dd67bbbecefa"
STAMP = "2026-01-01T12:00:00Z"
MEMORIES = "/v1/chat/memories"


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
def test_browser_scoped_memories(preview, width):
    browser, origin, expect = preview
    page = browser.new_page(
        locale="zh-CN", reduced_motion="reduce", viewport={"width": width, "height": 740}, service_workers="block",
    )
    page.set_default_timeout(10000)
    errors, requests, browser_ids = [], [], set()
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, POST, PUT, PATCH, DELETE, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, X-Chat-Browser, X-Request-ID, If-Match",
        "Cache-Control": "no-store",
    }
    items = []
    enabled = False
    offline = False
    version = 1
    last_etag = None
    dropped_header = False
    legacy = False
    rejected = []

    def intercept(route):
        nonlocal enabled, version, last_etag
        req = route.request
        url = urlsplit(req.url)
        path, method = url.path.rstrip("/"), req.method
        if method == "OPTIONS":
            route.fulfill(status=204, headers=headers)
            return
        if not path.startswith("/v1/"):
            if (method == "GET" and req.url.startswith(origin + "/")
                    and req.resource_type in {"document", "script", "stylesheet", "font", "image"}):
                route.continue_()
            else:
                route.abort()
            return
        browser_ids.add(req.headers.get("x-chat-browser"))
        if path == "/v1/chat/threads" and method == "GET":
            thread = {"id": THREAD, "title": "摘要测试会话", "folder_id": None, "updated_at": STAMP}
            route.fulfill(headers=headers, json={"items": [thread], "folders": [], "model": "mock"})
            return
        if path == "/v1/chat/threads/" + THREAD and method == "GET":
            sources = [
                {"tool": tool, "label": label, "source": "测试来源", "status": "ok",
                 "path": "/chat", "summary": "历史引用 · " + label}
                for tool, label in [("context", "会话摘要"), ("recall", "长期记忆")]
            ]
            turn = {"id": "turn", "question": "之前讨论了什么？", "engine": "openai",
                    "state": "completed", "answer": "测试回答", "sources": sources}
            route.fulfill(headers=headers, json={"items": [turn]})
            return
        if not path.startswith(MEMORIES):
            errors.append(f"Unexpected API call {method} {path}")
            route.abort()
            return
        body = req.post_data_json if req.post_data else None
        query = parse_qs(url.query)
        requests.append((method, path, body, query))
        if method == "GET" and path == MEMORIES:
            if offline:
                route.fulfill(status=503, headers=headers, json={"detail": "模拟读取失败"})
                return
            summary = "仅限当前会话的摘要" if query == {"thread_id": [THREAD]} else None
            result = {"items": items, "enabled": enabled, "summary": summary, "recent_limit": 8}
            last_etag = None
            if not legacy:
                result["revision"] = f"{version:064x}"
                last_etag = f'"{version:064x}"'
            route.fulfill(headers=headers, json=result)
            return
        match = req.headers.get("if-match")
        if not match or match != last_etag:
            errors.append(f"{method} {path} did not use the last quoted revision")
        if dropped_header or not match or match != f'"{version:064x}"':
            status = 428 if dropped_header or not match else 412
            rejected.append((method, path, status))
            route.fulfill(status=status, headers=headers, json={"detail": "模拟版本冲突"})
            return
        if method == "PUT" and path == MEMORIES + "/settings":
            enabled = body["enabled"]
        elif method == "POST" and path == MEMORIES:
            items.insert(0, {"id": str(len(items) + 1), "updated_at": STAMP, **body})
        elif method == "PATCH" and path == MEMORIES + "/1":
            items[0]["text"] = body["text"]
        elif method == "DELETE" and path == MEMORIES + "/2":
            items.pop(0)
        elif method == "DELETE" and path == MEMORIES:
            items.clear()
        else:
            errors.append(f"Unexpected memory mutation {method} {path}")
            route.abort()
            return
        version += 1
        route.fulfill(status=204, headers=headers)

    page.route("**/*", intercept)
    try:
        page.goto(origin + "/chat")
        expect(page.locator(".chat-model")).to_have_text("mock")
        composer = page.get_by_label("输入问题", exact=True)
        composer.fill("未发送的草稿")
        assert not requests
        entry = page.get_by_role("button", name="管理记忆", exact=True)
        entry.click()
        dialog = page.get_by_role("dialog")
        toggle = dialog.get_by_role("switch", name="跨会话记忆")
        expect(toggle).to_have_attribute("aria-checked", "false")
        expect(dialog).to_contain_text("当前会话暂无摘要")
        assert requests[-1] == ("GET", MEMORIES, None, {})

        def button(name):
            return dialog.get_by_role("button", name=name, exact=True)

        def fits():
            assert page.evaluate("""() => ['html', '.chat-header', 'dialog[open]'].every(selector => {
                const node = document.querySelector(selector);
                return node.scrollWidth <= node.clientWidth + 1;
            })""")

        fits()
        button("添加记忆").click()
        # Match accessible names, excluding the current textarea value and option text.
        editor = dialog.get_by_role("textbox", name="记忆内容", exact=True)
        kind = dialog.get_by_role("combobox", name="记忆类型", exact=True)
        editor.fill("    ")
        expect(button("保存记忆")).to_be_disabled()
        editor.fill("研" * 401)
        expect(button("保存记忆")).to_be_disabled()
        page.keyboard.press("Escape")
        expect(button("添加记忆")).to_be_focused()
        button("添加记忆").click()
        editor.fill("  先给结论  ")
        button("保存记忆").click()
        expect(dialog.locator("li")).to_contain_text("先给结论")
        expect(toggle).to_have_attribute("aria-checked", "false")
        toggle.press("Space")
        expect(toggle).to_have_attribute("aria-checked", "true")
        button("编辑记忆 1").click()
        expect(editor).to_have_value("先给结论")
        expect(kind).to_be_disabled()
        expect(kind).to_have_value("preference")
        expect(button("保存记忆")).to_be_disabled()
        editor.fill("先给结论并列明依据")
        button("保存记忆").click()
        expect(dialog.locator("li")).to_contain_text("先给结论并列明依据")
        button("添加记忆").click()
        expect(kind).to_be_enabled()
        kind.select_option("research")
        expect(kind).to_have_value("research")
        editor.fill("研究成交量因子")
        fits()
        button("保存记忆").click()
        expect(dialog.locator("li")).to_have_count(2)
        button("删除记忆 1").click()
        button("取消").click()
        expect(dialog.locator("li")).to_have_count(2)
        button("删除记忆 1").click()
        button("确认删除").click()
        expect(dialog.locator("li")).to_have_count(1)
        button("清空长期记忆").click()
        button("确认清空").click()
        expect(dialog).to_contain_text("尚未保存记忆")
        toggle.click()
        expect(toggle).to_have_attribute("aria-checked", "false")
        page.keyboard.press("Escape")
        expect(entry).to_be_focused()
        expect(composer).to_have_value("未发送的草稿")
        writes = [(method, path, body) for method, path, body, _ in requests if method != "GET"]
        assert writes == [
            ("POST", MEMORIES, {"kind": "preference", "text": "先给结论"}),
            ("PUT", MEMORIES + "/settings", {"enabled": True}),
            ("PATCH", MEMORIES + "/1", {"text": "先给结论并列明依据"}),
            ("POST", MEMORIES, {"kind": "research", "text": "研究成交量因子"}),
            ("DELETE", MEMORIES + "/2", None), ("DELETE", MEMORIES, None),
            ("PUT", MEMORIES + "/settings", {"enabled": False}),
        ]
        for index, request in enumerate(requests):
            if request[0] != "GET":
                assert requests[index + 1] == ("GET", MEMORIES, None, {})

        if width < 850:
            page.get_by_role("button", name="历史会话", exact=True).click()
        page.get_by_role("button", name="摘要测试会话", exact=True).click()
        expect(page.locator(".chat-source")).to_have_count(2)
        offline = True
        page.locator(".chat-source summary").first.click()
        page.get_by_role("button", name="查看会话摘要", exact=True).click()
        expect(dialog.get_by_role("alert")).to_contain_text("无法读取记忆")
        offline = False
        button("重新读取").click()
        expect(dialog.locator(".memory-summary p")).to_be_visible()
        expect(dialog.locator(".memory-summary p")).to_have_text("仅限当前会话的摘要")
        assert requests[-1] == ("GET", MEMORIES, None, {"thread_id": [THREAD]})
        button("关闭记忆管理").click()
        page.locator(".chat-source summary").last.click()
        page.get_by_role("button", name="管理长期记忆", exact=True).click()
        expect(toggle).to_be_visible()
        fits()

        # A second tab enables sharing and adds a note while this tab is editing.
        button("添加记忆").click()
        editor.fill("尚未同意分享的草稿")
        enabled = True
        items.append({"id": "1", "kind": "research", "text": "另一页的研究笔记", "updated_at": STAMP})
        version += 1
        button("保存记忆").click()
        conflict = dialog.locator(".memory-conflict")
        draft = conflict.get_by_role("textbox")
        expect(conflict).to_contain_text("本次操作未生效")
        expect(draft).to_have_value("尚未同意分享的草稿")
        expect(draft).not_to_be_editable()
        expect(button("保存记忆")).to_have_count(0)
        expect(toggle).to_have_attribute("aria-checked", "true")
        expect(dialog.locator("li")).to_contain_text("另一页的研究笔记")
        fits()

        # The conflict draft survives a failed refresh. Reopening loads the newer text.
        button("编辑记忆 1").click()
        editor.fill("本地修改")
        items[0]["text"] = "另一页的更新"
        version += 1
        offline = True
        button("保存记忆").click()
        expect(button("重新读取")).to_be_visible()
        expect(draft).to_have_value("本地修改")
        expect(button("保存记忆")).to_have_count(0)
        expect(toggle).to_have_count(0)
        offline = False
        button("重新读取").click()
        expect(dialog.locator("li")).to_contain_text("另一页的更新")
        expect(draft).to_have_value("本地修改")
        button("编辑记忆 1").click()
        expect(editor).to_have_value("另一页的更新")
        button("取消").click()

        button("删除记忆 1").click()
        items[0]["text"] = "删除前刚刚更新"
        version += 1
        button("确认删除").click()
        expect(conflict).to_be_visible()
        expect(dialog.locator("li")).to_contain_text("删除前刚刚更新")
        expect(button("确认删除")).to_have_count(0)
        button("删除记忆 1").click()
        expect(dialog.locator("blockquote")).to_have_text("删除前刚刚更新")
        button("取消").click()

        button("清空长期记忆").click()
        expect(dialog).to_contain_text("确认清空全部 1 条")
        items.append({"id": "2", "kind": "preference", "text": "其他窗口新增", "updated_at": STAMP})
        version += 1
        button("确认清空").click()
        expect(conflict).to_be_visible()
        expect(button("确认清空")).to_have_count(0)
        expect(dialog.locator("li")).to_have_count(2)
        button("清空长期记忆").click()
        expect(dialog).to_contain_text("确认清空全部 2 条")
        button("确认清空").click()
        expect(dialog).to_contain_text("尚未保存记忆")

        # Simulate a proxy stripping the precondition. No unconditional retry is allowed.
        enabled = False
        version += 1
        dropped_header = True
        toggle.click()
        expect(toggle).to_have_attribute("aria-checked", "false")
        expect(conflict).to_be_visible()
        dropped_header = False
        assert rejected == [
            ("POST", MEMORIES, 412), ("PATCH", MEMORIES + "/1", 412),
            ("DELETE", MEMORIES + "/1", 412), ("DELETE", MEMORIES, 412),
            ("PUT", MEMORIES + "/settings", 428),
        ]
        assert len([req for req in requests if req[0] != "GET"]) == len(writes) + len(rejected) + 1

        button("关闭记忆管理").click()
        legacy = True
        entry.click()
        expect(dialog.get_by_role("alert")).to_contain_text("记忆版本无效")
        expect(toggle).to_have_count(0)
        expect(button("添加记忆")).to_have_count(0)
        legacy = False
        button("重新读取").click()
        expect(toggle).to_have_attribute("aria-checked", "false")
        fits()
        assert len(browser_ids) == 1 and None not in browser_ids
        assert not errors
    finally:
        page.close()
