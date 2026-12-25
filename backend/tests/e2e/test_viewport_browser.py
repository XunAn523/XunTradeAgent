"""Read-only viewport regression check for a running local Paper frontend."""
import os
from urllib.parse import urlsplit

import pytest


# Check actual landmarks, not just the document: a clipped page also has no scrollbar.
LANDMARKS = {
    "workspace": ".workspace-grid",
    "market": ".market-query-panel, .market-workspace",
    "watchlist": ".watchlist-toolbar, .watchlist-table-card__header, .watchlist-detail__actions",
    "chat": ".chat-editor, .chat-main footer",
    "research": ".research-controlbar, .research-composer textarea",
    "workflows": ".wf-header, .wf-toolbar",
    "strategies": ".strategy-authoring-create, .strategy-authoring-layout, .factor-mining-notice",
    "factors": ".lab-columns, .lab-pane:first-child .research-actions",
    "backtests": ".lab-columns, .lab-pane:first-child .research-actions",
    "terminal": ".terminal-toolbar, .terminal-ticket__actions, .terminal-dock",
    "paper": ".paper-setup, .paper-bindings",
    "runtime": ".runtime-switch, .runtime-health",
}
DESKTOPS = [(1366, 610), (1280, 650), (1366, 768), (1920, 1080), (2048, 990), (1152, 1880)]


@pytest.mark.browser
def test_workspace_viewports():
    url = os.getenv("XUNTRADE_VIEWPORT_TEST_URL")
    if not url:
        pytest.skip("Set XUNTRADE_VIEWPORT_TEST_URL to the local Paper frontend origin")
    origin = urlsplit(url)
    assert origin.scheme == "http" and origin.hostname in {"127.0.0.1", "localhost", "::1"}
    assert not (origin.username or origin.password or origin.query or origin.fragment)
    playwright = pytest.importorskip("playwright.sync_api")
    failures = []
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(channel=os.getenv("XUNTRADE_BROWSER_CHANNEL", "msedge"))
        page = browser.new_page(locale="zh-CN", reduced_motion="reduce")
        page.set_default_timeout(12000)
        page.on("pageerror", lambda error: failures.append(str(error)))
        for route, landmarks in LANDMARKS.items():
            page.set_viewport_size({"width": 1366, "height": 768})
            page.goto(url.rstrip("/") + "/" + route)
            page.locator(landmarks.split(",")[0]).first.wait_for()
            page.evaluate("document.fonts.ready")
            for width, height in DESKTOPS:
                page.set_viewport_size({"width": width, "height": height})
                problems = page.evaluate("""async selectors => {
                    await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)));
                    const d = document.documentElement;
                    const page = document.querySelector('main.app-main > section, main.app-main > div');
                    const issues = [];
                    for (const el of [d, page]) {
                        if (el.scrollHeight > el.clientHeight + 1 || el.scrollWidth > el.clientWidth + 1)
                            issues.push([el.className, el.scrollWidth-el.clientWidth, el.scrollHeight-el.clientHeight]);
                    }
                    for (const el of document.querySelectorAll(selectors + ', .reference-nav__item')) {
                        const r = el.getBoundingClientRect();
                        if (!r.width || !r.height || r.left < -1 || r.top < -1 ||
                            r.right > innerWidth + 1 || r.bottom > innerHeight + 1)
                            issues.push([el.className, r.x, r.y, r.bottom]);
                    }
                    return issues;
                }""", landmarks)
                if problems:
                    failures.append((route, width, height, problems))
            if route == "runtime":
                for name, selector in [("业务队列", ".runtime-queues"), ("Kafka 消费", ".runtime-kafka"),
                                       ("隔离恢复", ".runtime-recovery")]:
                    page.get_by_role("button", name=name, exact=True).click()
                    page.locator(selector).wait_for()
            if route in {"research", "terminal"} and page.locator(".pa-workflow-panel").count():
                summary = page.locator(".pa-workflow-panel > summary")
                summary.click()
                page.locator(".pa-workflow-body").wait_for()
                summary.press("Escape")
                assert not page.locator(".pa-workflow-body").is_visible()
            page.set_viewport_size({"width": 390, "height": 844})
            if page.evaluate("document.documentElement.scrollWidth > innerWidth + 1"):
                failures.append((route, "mobile overflow"))
        browser.close()
    assert not failures, failures
