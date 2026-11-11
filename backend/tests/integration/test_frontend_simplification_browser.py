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
    baseline_frontend = os.getenv('XUNTRADE_UI_BASELINE_FRONTEND')
    if baseline_frontend:
        assert label == 'baseline-visible'
    directory = directory / label
    async with browser_app(fresh_database_url, tmp_path, directory, production=True, frontend_root=baseline_frontend) as app:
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
                          const visible = el => {
                            const closed = el.closest('details:not([open])');
                            if (closed && !closed.querySelector(':scope > summary')?.contains(el)) return false;
                            return el.checkVisibility() && !!(el.offsetWidth || el.offsetHeight || el.getClientRects().length);
                          };
                          return {visible_controls:[...document.querySelectorAll('main button,main input,main select,main textarea,main summary')].filter(visible).length,
                            visible_sections:[...document.querySelectorAll('main section,main article')].filter(visible).length,
                            undersized_buttons:[...document.querySelectorAll('main button:not(:disabled)')].filter(visible).map(el=>({label:el.getAttribute('aria-label')||el.textContent,rect:el.getBoundingClientRect()})).filter(item=>item.rect.width < (innerWidth < 768 ? 43.9 : 31.9) || item.rect.height < (innerWidth < 768 ? 43.9 : 31.9)).map(item=>item.label),
                            horizontal_overflow:document.documentElement.scrollWidth > innerWidth};
                        }""")
                        evidence.append({'route': route, 'width': width, **counts})
                        if label == 'current':
                            assert not counts['horizontal_overflow'], (route, width)
                            assert not counts['undersized_buttons'], (route, width, counts['undersized_buttons'])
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


@pytest.mark.browser
@pytest.mark.integration
async def test_navigation_groups_preserve_deep_links_history_and_live_terminal(fresh_database_url, tmp_path):
    from playwright.async_api import async_playwright, expect
    directory = Path(__file__).resolve().parents[2] / 'var/validation/frontend-simplification-20261111/navigation'
    async with browser_app(fresh_database_url, tmp_path, directory) as app:
        async with async_playwright() as p:
            browser = await p.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
            try:
                page = await browser.new_page(viewport={'width': 1440, 'height': 1000})
                deep = '/factors?run=00000000-0000-4000-8000-000000000001&revision=2'
                await page.goto(app.web_url + deep)
                await expect(page.get_by_role('navigation', name='主要功能').get_by_role('link')).to_have_count(6)
                await expect(page.get_by_role('link', name='研究', exact=True)).to_have_attribute('aria-current', 'page')
                contrasts = await page.locator('.application-navigation a,.workflow-navigation a').evaluate_all("""items => items.map(el => {
                  const rgb = value => value.match(/[\\d.]+/g).slice(0,3).map(Number);
                  const luminance = values => values.map(v=>v/255).map(v=>v<=.04045?v/12.92:((v+.055)/1.055)**2.4).reduce((sum,v,i)=>sum+v*[.2126,.7152,.0722][i],0);
                  let bg=el;while(bg.parentElement && ['transparent','rgba(0, 0, 0, 0)'].includes(getComputedStyle(bg).backgroundColor))bg=bg.parentElement;
                  const fg=luminance(rgb(getComputedStyle(el).color)),back=luminance(rgb(getComputedStyle(bg).backgroundColor));
                  return (Math.max(fg,back)+.05)/(Math.min(fg,back)+.05);
                })""")
                assert contrasts and min(contrasts) >= 4.5
                await page.get_by_role('button', name='收起导航', exact=True).focus()
                await expect(page.get_by_role('button', name='收起导航', exact=True)).to_be_focused()
                await page.get_by_role('link', name='Agent 研究', exact=True).click()
                await page.go_back()
                assert page.url.endswith(deep)
                await page.reload()
                assert page.url.endswith(deep)
                await page.get_by_role('button', name='收起导航', exact=True).click()
                await page.reload()
                await expect(page.get_by_role('button', name='展开导航', exact=True)).to_be_visible()
                await page.get_by_role('button', name='展开导航', exact=True).click()
                await page.get_by_role('link', name='交易终端', exact=True).click()
                await expect(page.get_by_role('heading', name='交易终端', exact=True)).to_be_visible()
                await expect(page.get_by_label('主导航').get_by_role('link', name='交易终端', exact=True)).to_have_attribute('aria-current', 'page')
                await page.screenshot(path=str(directory / 'desktop.png'), full_page=True)
                await page.set_viewport_size({'width': 390, 'height': 844})
                await page.get_by_role('button', name='更多功能', exact=True).click()
                await page.get_by_role('navigation', name='更多功能', exact=True).get_by_role('link', name='Paper', exact=True).click()
                await expect(page.get_by_role('heading', name='Paper 执行与审计', exact=True)).to_be_visible()
                await page.get_by_role('button', name='更多功能', exact=True).click()
                await page.get_by_role('navigation', name='更多功能', exact=True).get_by_role('link', name='交易终端', exact=True).click()
                await expect(page.get_by_role('heading', name='交易终端', exact=True)).to_be_visible()
                await page.screenshot(path=str(directory / 'mobile.png'), full_page=True)
                await page.goto(app.web_url + '/backtest?run=00000000-0000-4000-8000-000000000001')
                await expect(page.get_by_role('heading', name='版本回测', exact=True)).to_be_visible()
                assert page.url.endswith('/backtests?run=00000000-0000-4000-8000-000000000001')
            finally:
                await browser.close()
