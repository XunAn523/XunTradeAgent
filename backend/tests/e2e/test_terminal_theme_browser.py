"""Opt-in browser check for a running local Paper deployment with the replay fixture."""
from __future__ import annotations

import os
from urllib.parse import urlsplit

import pytest


@pytest.mark.browser
def test_daylight_replay_and_theme_persistence():
    url = os.getenv("XUNTRADE_THEME_TEST_URL")
    if not url:
        pytest.skip("Set XUNTRADE_THEME_TEST_URL to the local frontend origin")
    origin = urlsplit(url)
    assert origin.scheme == "http" and origin.hostname in {"127.0.0.1", "localhost", "::1"}
    assert not (origin.username or origin.password or origin.query or origin.fragment)
    playwright = pytest.importorskip("playwright.sync_api")

    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(
            channel=os.getenv("XUNTRADE_BROWSER_CHANNEL", "msedge"), headless=True,
        )
        page = browser.new_page(viewport={"width": 1600, "height": 970}, reduced_motion="reduce")
        page.set_default_timeout(15000)
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.goto(url.rstrip("/") + "/research")
        root = page.locator("html")
        assert root.get_attribute("data-theme") == "light"
        source = page.locator("select").filter(has_text="内置模拟数据")
        source.select_option(value="parquet_replay")
        # Check resolved roles after the route stylesheet has loaded.
        palette = page.evaluate("""() => {
            const style = getComputedStyle(document.documentElement);
            return ['--color-bg-page', '--color-text-primary', '--day-accent', '--chart-down']
                .map(key => style.getPropertyValue(key).trim().toLowerCase());
        }""")
        assert palette == ["#f4f4f4", "#1f1f1e", "#d07d33", "#cf222e"]
        assert page.locator(".research-run-button").evaluate(
            "button => getComputedStyle(button).backgroundColor"
        ) == "rgb(31, 29, 26)"
        search = page.get_by_placeholder("搜索 600519 或模拟标的名称")
        search.fill("600519")
        page.locator('button[role="option"]').first.click()
        page.get_by_title("获取并验证当前数据快照").click()
        canvas = page.locator(".interactive-candle-chart__paint").first
        canvas.wait_for(state="visible")
        instrument = search.input_value()
        assert "600519" in instrument
        # Read actual opaque candle pixels. A change to CSS alone cannot repaint a canvas.
        read_candle = """canvas => {
          const {width, height} = canvas;
          const pixels = canvas.getContext('2d').getImageData(0, 0, width, height).data;
          const color = getComputedStyle(canvas).getPropertyValue('--chart-up').trim();
          const rgb = parseInt(color.slice(1), 16);
          for (let i = 0; i < pixels.length; i += 4) {
            const value = pixels[i] * 65536 + pixels[i + 1] * 256 + pixels[i + 2];
            if (pixels[i + 3] === 255 && value === rgb) return color;
          }
          return null;
        }"""
        day = canvas.evaluate(read_candle)
        assert day == "#1a7f37"
        page.get_by_role("button", name="切换到夜间模式").click()
        assert root.get_attribute("data-theme") == "dark"
        night = canvas.evaluate(read_candle)
        assert night and night != day
        assert search.input_value() == instrument
        page.reload()
        page.get_by_role("button", name="切换到日间模式").wait_for()
        assert root.get_attribute("data-theme") == "dark"
        page.set_viewport_size({"width": 390, "height": 844})
        page.get_by_role("button", name="切换到日间模式").click()
        assert root.get_attribute("data-theme") == "light"
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")

        # A browser may refuse both the initial read and subsequent writes.
        page.add_init_script("""Object.defineProperty(window, 'localStorage', {
            get() { throw new DOMException('Disabled', 'SecurityError'); }
        })""")
        page.goto(url.rstrip("/") + "/workspace")
        page.get_by_role("button", name="切换到夜间模式").click()
        assert root.get_attribute("data-theme") == "dark"
        assert not errors
        browser.close()
