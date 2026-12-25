"""Opt-in local layout check with a populated public 600519 tape and Tick history."""
import os
from urllib.parse import urlsplit

import pytest


@pytest.mark.browser
def test_tape_tracks_chart_and_keeps_scroll_position():
    url = os.getenv("XUNTRADE_TAPE_TEST_URL")
    if not url:
        pytest.skip("Set XUNTRADE_TAPE_TEST_URL to the local market preview origin")
    origin = urlsplit(url)
    assert origin.scheme == "http" and origin.hostname in {"127.0.0.1", "localhost", "::1"}
    assert not (origin.username or origin.password or origin.query or origin.fragment)
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(channel=os.getenv("XUNTRADE_BROWSER_CHANNEL", "msedge"))
        page = browser.new_page(viewport={"width": 1440, "height": 900}, reduced_motion="reduce")
        page.set_default_timeout(20000)
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.goto(url.rstrip("/") + "/market")
        page.locator(".market-source-picker select").select_option(value="tencent_cn_public")
        page.locator(".market-search-field input").fill("600519")
        page.locator(".market-search-suggestions [role=option]").first.click()
        page.locator(".market-chart-card canvas").first.wait_for()
        rows = page.locator(".market-trade-tape__rows")
        rows.wait_for()

        def aligned(follow=True):
            page.wait_for_function("""follow => {
                const find = s => document.querySelector(s);
                const bottom = e => e.getBoundingClientRect().bottom;
                const live = find('.market-trade-tape__rows');
                const viewport = live || find('.tick-scroll');
                const panel = find('.market-side-panel--tape');
                const card = find('.market-chart-card');
                const readout = find('.interactive-candle-chart__readout');
                if (!viewport || !readout || !panel || !card || viewport.clientHeight < 80) return false;
                if (Math.abs(bottom(panel) - bottom(card)) > 1 ||
                    Math.abs(bottom(viewport) - bottom(readout)) > 1 ||
                    panel.scrollHeight > panel.clientHeight + 1) return false;
                if (!live || !follow) return true;
                const last = live.querySelector('.market-trade-tape__row:last-child');
                return last && Math.abs(bottom(last) - bottom(viewport)) < 2 &&
                    live.scrollHeight - live.scrollTop - live.clientHeight <= 1;
            }""", arg=follow, timeout=5000)

        for width, height in [(1440, 900), (1920, 1080), (1366, 768), (1024, 640),
                              (1180, 650), (1280, 559), (1280, 800)]:
            page.set_viewport_size({"width": width, "height": height})
            aligned()
            assert page.locator(".market-chart-meta").evaluate(
                "el => el.scrollWidth <= el.clientWidth + 1 && el.scrollHeight <= el.clientHeight + 1"
            ), (width, height)
        assert rows.evaluate("el => el.clientHeight > 360 && el.scrollTop > 0")
        rows.evaluate("el => { el.scrollTop = 0; }")
        page.wait_for_function("""() => document.querySelector('.market-trade-tape__virtual-window')
            .style.transform === 'translateY(0px)'""", timeout=4000)
        page.get_by_title("指标", exact=True).click()
        page.get_by_title("MACD 12/26/9", exact=True).click()
        aligned(follow=False)
        assert rows.evaluate("el => el.scrollTop") == 0
        page.locator(".tick-tab").click()
        page.locator(".tick-controls select").first.select_option("trade")
        page.locator(".tick-scroll tbody tr").first.wait_for()
        for width, height in [(1280, 800), (1024, 640), (1366, 768), (1280, 800)]:
            page.set_viewport_size({"width": width, "height": height})
            aligned()
        assert page.locator(".tick-scroll").evaluate("el => el.scrollHeight > el.clientHeight")
        page.locator(".tick-tab").click()
        aligned(follow=False)
        assert rows.evaluate("el => el.scrollTop") == 0
        page.set_viewport_size({"width": 390, "height": 844})
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        assert rows.evaluate("el => el.clientHeight > 0 && el.scrollHeight > el.clientHeight")
        assert not errors
        browser.close()
