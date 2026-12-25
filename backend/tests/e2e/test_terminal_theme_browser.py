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
            return ['--color-bg-canvas', '--color-text-primary', '--color-accent-primary',
                    '--chart-down', '--color-border-default']
                .map(key => style.getPropertyValue(key).trim().toLowerCase());
        }""")
        assert palette == ["#f5f4f1", "#3f3b37", "#d07d33", "#cf222e", "#e8e8e6"]
        assert page.locator("body").evaluate(
            "el => getComputedStyle(el).backgroundColor"
        ) == "rgb(245, 244, 241)"
        background = "el => getComputedStyle(el).backgroundColor"
        assert page.locator(".reference-logo").evaluate(background) == "rgb(69, 64, 60)"
        start = page.locator(".research-run-button")
        assert start.is_disabled()
        search = page.get_by_placeholder("搜索 600519 或模拟标的名称")
        search.fill("600519")
        page.locator('button[role="option"]').first.click()
        page.get_by_title("获取并验证当前数据快照").click()
        canvas = page.locator(".interactive-candle-chart__paint").first
        canvas.wait_for(state="visible")
        instrument = search.input_value()
        assert "600519" in instrument
        # The canvas must repaint both candles and translucent volume bars.
        grid = page.locator(".interactive-candle-chart__grid").first
        assert grid.evaluate("el => getComputedStyle(el).stroke") == "rgb(232, 232, 230)"
        read_candle = """(canvas, volumeAlpha) => {
          const {width, height} = canvas;
          const pixels = canvas.getContext('2d').getImageData(0, 0, width, height).data;
          const color = getComputedStyle(canvas).getPropertyValue('--chart-up').trim().toLowerCase();
          const rgb = parseInt(color.slice(1), 16);
          let body = false, volumePixels = 0;
          for (let i = 0; i < pixels.length; i += 4) {
            const value = pixels[i] * 65536 + pixels[i + 1] * 256 + pixels[i + 2];
            if (pixels[i + 3] === 255 && value === rgb) body = true;
            if (i >= pixels.length * 0.75 && Math.abs(pixels[i + 3] / 255 - volumeAlpha) < 0.005)
              volumePixels++;
          }
          return body && volumePixels > 30 ? color : null;
        }"""
        assert canvas.evaluate(read_candle, 0.25) == "#1a7f37"
        assert start.evaluate(background) == "rgb(26, 127, 55)"
        badge = page.locator(".interactive-candle-chart__last-box").first
        direction = badge.evaluate("el => el.parentElement.dataset.candle")
        assert direction in {"up", "down"}
        up = direction == "up"
        fill = "el => getComputedStyle(el).fill"
        line = page.locator(".interactive-candle-chart__last-price").first
        assert badge.evaluate(fill) == ("rgb(26, 127, 55)" if up else "rgb(207, 34, 46)")
        assert line.evaluate("el => getComputedStyle(el).stroke") == badge.evaluate(fill)
        page.get_by_role("button", name="切换到夜间模式").click()
        assert root.get_attribute("data-theme") == "dark"
        assert page.locator("body").evaluate(background) == "rgb(48, 46, 44)"
        assert page.locator(".reference-logo").evaluate(background) == "rgb(236, 236, 234)"
        assert start.evaluate(background) == "rgb(115, 216, 143)"
        assert grid.evaluate("el => getComputedStyle(el).stroke") == "rgb(80, 81, 83)"
        assert canvas.evaluate(read_candle, 0.30) == "#3fb950"
        assert search.input_value() == instrument
        # A narrower panel must leave enough space for the label and its background.
        page.set_viewport_size({"width": 1280, "height": 800})
        page.wait_for_function("""() => {
            const badge = document.querySelector('.interactive-candle-chart__last-box');
            return badge && badge.getBoundingClientRect().right <=
                badge.ownerSVGElement.getBoundingClientRect().right + 0.5;
        }""")
        assert badge.evaluate(fill) == ("rgb(115, 216, 143)" if up else "rgb(255, 146, 139)")
        assert line.evaluate("el => getComputedStyle(el).stroke") == (
            "rgb(63, 185, 80)" if up else "rgb(248, 81, 73)"
        )
        page.reload()
        page.get_by_role("button", name="切换到日间模式").wait_for()
        assert root.get_attribute("data-theme") == "dark"
        assert root.evaluate(background) == "rgb(48, 46, 44)"
        page.set_viewport_size({"width": 390, "height": 844})
        page.get_by_role("button", name="切换到日间模式").click()
        assert root.get_attribute("data-theme") == "light"
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")

        # Test a configured provider even on a host with no credentials.
        page.route("**/v1/chat/threads", lambda route: route.fulfill(
            json={"items": [], "folders": [], "model": "offline-test"}))
        page.route("**/v1/chat/ask", lambda route: route.abort())
        page.goto(url.rstrip("/") + "/chat")
        page.get_by_role("button", name="历史会话", exact=True).click()
        page.mouse.move(140, 220)  # Keep the pointer off the new chat action.
        playwright.expect(page.locator(".chat-new")).to_have_css("background-color", "rgb(39, 93, 155)")
        overlay = page.get_by_role("button", name="关闭会话遮罩", exact=True)
        shade = overlay.evaluate(background)
        assert shade.startswith("rgba(")
        exposed = {"x": overlay.bounding_box()["width"] - 20, "y": 90}
        overlay.hover(position=exposed)
        assert overlay.evaluate(background) == shade
        overlay.click(position=exposed)
        playwright.expect(overlay).to_be_hidden()
        page.get_by_role("button", name="历史会话", exact=True).click()
        page.get_by_role("button", name="关闭历史会话", exact=True).click()
        playwright.expect(page.locator(".chat-history")).to_be_hidden()
        page.locator(".chat-editor textarea").fill("主题测试")
        send = page.get_by_role("button", name="发送问题")
        playwright.expect(send).to_be_enabled()
        playwright.expect(send).to_have_css("background-color", "rgb(39, 93, 155)")
        page.get_by_role("button", name="切换到夜间模式").click()
        playwright.expect(send).to_have_css("background-color", "rgb(157, 194, 255)")

        # A browser may refuse both the initial read and subsequent writes.
        page.add_init_script("""Object.defineProperty(window, 'localStorage', {
            get() { throw new DOMException('Disabled', 'SecurityError'); }
        })""")
        page.goto(url.rstrip("/") + "/workspace")
        page.get_by_role("button", name="切换到夜间模式").click()
        assert root.get_attribute("data-theme") == "dark"
        assert not errors
        browser.close()
