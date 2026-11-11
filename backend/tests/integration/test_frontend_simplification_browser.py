"""Owned API/PG/production UI acceptance for the frontend simplification batches."""
import json
import os
from pathlib import Path

import pytest

from tests.browser_runtime import browser_app


ROUTES = ('workspace', 'market', 'watchlist', 'research', 'factors', 'strategies',
          'backtests', 'paper', 'terminal', 'runtime')
SIZES = ((1440, 1000), (1280, 800), (390, 844))


@pytest.mark.browser
@pytest.mark.integration
async def test_production_screens_at_three_sizes_and_connection_failure(fresh_database_url, tmp_path):
    from playwright.async_api import async_playwright, expect

    directory = Path(__file__).resolve().parents[2] / 'var/validation/frontend-simplification-20261111'
    label = os.getenv('XUNTRADE_UI_MEASUREMENT', 'current')
    assert label.replace('-', '').isalnum()
    directory = directory / label
    async with browser_app(fresh_database_url, tmp_path, directory, production=True) as app:
        async with async_playwright() as p:
            browser = await p.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
            evidence = []
            try:
                for width, height in SIZES:
                    context = await browser.new_context(viewport={'width': width, 'height': height})
                    page = await context.new_page()
                    errors = []
                    page.on('pageerror', lambda error: errors.append(str(error)))
                    async def owned_api(route):
                        from urllib.parse import urlsplit
                        parsed = urlsplit(route.request.url)
                        await route.continue_(url=app.api_url + parsed.path + ('?' + parsed.query if parsed.query else ''))
                    await page.route('**/v1/**', owned_api)
                    for route in ROUTES:
                        await page.goto(app.web_url + '/' + route)
                        await expect(page.get_by_role('heading').first).to_be_visible()
                        await page.wait_for_load_state('networkidle')
                        await page.screenshot(path=str(directory / f'{route}-{width}.png'), full_page=True)
                        counts = await page.evaluate("""() => {
                          const visible = el => !!(el.offsetWidth || el.offsetHeight || el.getClientRects().length);
                          return {visible_controls:[...document.querySelectorAll('main button,main input,main select,main textarea')].filter(visible).length,
                            visible_sections:[...document.querySelectorAll('main section,main article')].filter(visible).length,
                            horizontal_overflow:document.documentElement.scrollWidth > innerWidth};
                        }""")
                        evidence.append({'route': route, 'width': width, **counts})
                    await context.close()
                    assert not errors, errors
                context = await browser.new_context(viewport={'width': 1440, 'height': 1000})
                page = await context.new_page()
                await page.route('**/v1/**', lambda route: route.abort('connectionfailed'))
                await page.goto(app.web_url + '/factors')
                await expect(page.get_by_role('alert').first).to_contain_text('无法连接 API')
                await page.screenshot(path=str(directory / 'api-unavailable.png'), full_page=True)
                await context.close()
                (directory / 'screens.json').write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding='utf-8')
            finally:
                await browser.close()
