"""Opt-in local Paper checks. Keep real scrollbar painting enabled in headless Edge."""
import base64
import os
from urllib.parse import urlsplit

import pytest


pytestmark = pytest.mark.browser


@pytest.fixture(scope="module")
def frontend():
    url = os.getenv("XUNTRADE_VIEWPORT_TEST_URL")
    if not url:
        pytest.skip("Set XUNTRADE_VIEWPORT_TEST_URL to a local Paper frontend")
    origin = urlsplit(url)
    assert origin.scheme == "http" and origin.hostname in {"127.0.0.1", "localhost", "::1"}
    assert not (origin.username or origin.password or origin.query or origin.fragment)
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(
            channel=os.getenv("XUNTRADE_BROWSER_CHANNEL", "msedge"),
            ignore_default_args=["--hide-scrollbars"],
        )
        yield browser, url.rstrip("/")
        browser.close()


@pytest.fixture
def tab(frontend):
    browser, origin = frontend
    page = browser.new_page(locale="zh-CN", viewport={"width": 1366, "height": 768}, reduced_motion="reduce")
    page.set_default_timeout(10000)
    errors = []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    yield page, origin
    page.close()
    assert not errors


def resize(page, width, height):
    page.set_viewport_size({"width": width, "height": height})
    page.evaluate("() => new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)))")


def geometry(page):
    return page.evaluate("""() => {
        const d = document.scrollingElement, main = document.querySelector('main.app-main');
        const menu = document.querySelector('.reference-mobile-menu');
        return {
          pageX: d.scrollWidth-d.clientWidth, pageY: d.scrollHeight-d.clientHeight,
          mainX: main.scrollWidth-main.clientWidth, mainY: main.scrollHeight-main.clientHeight,
          track: innerWidth-d.clientWidth, menuTop: menu?.getBoundingClientRect().top ?? null,
          scrim: !!document.querySelector('.chat-scrim')?.getClientRects().length
        };
    }""")


def test_resize_round_trip(tab, record_property):
    page, origin = tab
    page.goto(origin + "/watchlist")
    page.locator(".watchlist-toolbar").wait_for()
    for w, h in [(1181, 650), (1180, 650), (1280, 560), (1280, 559), (1020, 600), (900, 600),
                 (768, 500), (667, 375)]:
        resize(page, w, h)
        record_property(f"watchlist_{w}x{h}", str(geometry(page)))
    page.locator(".reference-nav__more").click()
    page.locator(".reference-mobile-menu").wait_for()
    record_property("landscape_navigation", str(geometry(page)))
    resize(page, 1366, 768)
    assert geometry(page)["pageY"] <= 1
    page.goto(origin + "/chat")
    page.locator(".chat-header").wait_for()
    resize(page, 849, 560)
    record_property("chat_849", str(geometry(page)))
    resize(page, 1366, 768)
    assert not geometry(page)["scrim"]
    page.goto(origin + "/workflows")
    page.locator(".wf-toolbar").wait_for()
    resize(page, 1024, 640)
    record_property("workflow_1024", str(geometry(page)))
    resize(page, 1366, 768)
    assert geometry(page)["mainY"] <= 1


def scrollbar_colors(page):
    """Read painted track and thumb colors, including any OS/browser auto-hide."""
    x = page.viewport_size["width"] - 12
    row = page.screenshot(clip={"x": x, "y": 18, "width": 12, "height": 1})
    return page.evaluate("""async png => {
        const image = new Image();
        image.src = 'data:image/png;base64,' + png;
        await image.decode();
        const ctx = document.createElement('canvas').getContext('2d');
        ctx.drawImage(image, 0, 0);
        return [0, 6].map(x => Array.from(ctx.getImageData(x, 0, 1, 1).data)
            .slice(0, 3).map(n => n.toString(16).padStart(2, '0')).join(''));
    }""", base64.b64encode(row).decode("ascii"))


def test_document_drag_and_navigation(tab):
    page, origin = tab
    resize(page, 667, 375)
    page.goto(origin + "/workspace")
    page.locator(".workspace-grid").wait_for()
    page.locator(".reference-nav__more").click()
    menu = page.locator(".reference-mobile-menu")
    menu.wait_for()
    assert geometry(page)["menuTop"] >= 0
    assert page.locator(".reference-rail").bounding_box()["width"] > 620
    for link in [menu.locator("a").first, menu.locator("a").last]:
        link.focus()
        assert link.evaluate("""el => {
            const box = el.getBoundingClientRect();
            return box.top >= 0 && box.bottom <= document.querySelector('.reference-rail').getBoundingClientRect().top;
        }""")
    page.keyboard.press("Escape")
    assert not menu.is_visible()
    assert page.locator(".reference-nav__more").evaluate("el => document.activeElement === el")
    for theme, track, rest, hover, pressed in (
        ("light", "f7f7f6", "797a7b", "5f5e5a", "3f3b37"),
        ("dark", "343332", "a5abb5", "c4c9d0", "ececea"),
    ):
        if theme == "dark":
            page.locator(".theme-toggle").click()
        assert page.locator("html").get_attribute("data-theme") == theme
        page.evaluate("scrollTo(0, 0)")
        assert geometry(page)["track"] == 12
        assert geometry(page)["pageY"] > 30
        page.mouse.move(230, 160)
        page.wait_for_timeout(5100)  # The thumb must still be painted after five idle seconds.
        assert scrollbar_colors(page) == [track, rest]
        page.mouse.move(661, 18)
        assert scrollbar_colors(page) == [track, hover]
        page.mouse.down()
        assert scrollbar_colors(page) == [track, pressed]
        page.mouse.move(661, 374, steps=10)
        page.mouse.up()
        page.wait_for_function("Math.abs(document.scrollingElement.scrollHeight-innerHeight-scrollY) <= 1")


def test_watchlist_columns_and_chat_draft(tab):
    page, origin = tab
    page.goto(origin + "/watchlist")
    page.locator(".watchlist-toolbar").wait_for()
    for w in (1020, 1019, 900, 800, 768, 667, 390, 320):
        resize(page, w, 600)
        dims = geometry(page)
        assert dims["pageX"] <= 1 and dims["mainX"] <= 1, (w, dims)
    if page.locator(".watchlist-detail__actions").count():
        resize(page, 900, 600)
        actions = page.locator(".watchlist-detail__actions")
        actions.scroll_into_view_if_needed()
        assert actions.evaluate("e => e.getBoundingClientRect().right <= document.documentElement.clientWidth + 1")
        resize(page, 667, 375)
        table = page.locator(".watchlist-table-wrap")
        table.evaluate("el => el.scrollIntoView({block:'center'})")
        rect = table.bounding_box()
        y = rect["y"] + rect["height"] - 5
        page.mouse.move(rect["x"] + 30, y)
        page.mouse.down()
        page.mouse.move(rect["x"] + rect["width"] - 2, y, steps=12)
        page.mouse.up()
        assert table.evaluate("el => el.scrollLeft > 0 && el.scrollWidth-el.clientWidth-el.scrollLeft <= 1")
    resize(page, 900, 560)
    page.goto(origin + "/chat")
    editor = page.locator(".chat-editor textarea")
    editor.fill("窗口缩放检查，保留草稿")
    for width in (850, 849, 667):
        resize(page, width, 475)
        assert not geometry(page)["scrim"]
    page.get_by_role("button", name="历史会话", exact=True).click()
    page.locator(".chat-history-close").wait_for()
    page.keyboard.press("Escape")
    assert not page.locator(".chat-history").is_visible()
    resize(page, 900, 560)
    assert page.locator(".chat-history").is_visible()
    assert editor.input_value() == "窗口缩放检查，保留草稿"


def test_narrow_routes_and_visible_scrollbars(tab):
    page, origin = tab
    routes = ("workspace", "watchlist", "market", "terminal", "paper", "chat", "research", "workflows",
              "factors", "strategies", "backtests", "runtime")
    issues = []
    for route in routes:
        resize(page, 1366, 768)
        page.goto(origin + "/" + route)
        page.locator("main.app-main > section, main.app-main > div").first.wait_for()
        for w, h in ((1280, 559), (1180, 650), (1100, 1200), (1024, 640), (900, 560), (768, 500),
                     (667, 375), (390, 844), (320, 480), (1181, 650), (1366, 768)):
            resize(page, w, h)
            d = geometry(page)
            if d["pageX"] > 1 or d["mainX"] > 1 or d["mainY"] > 1:
                issues.append((route, w, h, d))
            if d["pageY"] > 1 and d["track"] != 12:
                issues.append((route, w, "missing document scrollbar"))
            if h >= 560 and w >= 1181 and d["pageY"] > 1:
                issues.append((route, w, "desktop overflow"))
    assert not issues, issues
