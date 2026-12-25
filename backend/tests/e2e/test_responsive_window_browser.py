"""Opt-in local Paper checks. Keep real scrollbar painting enabled in headless Edge."""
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
