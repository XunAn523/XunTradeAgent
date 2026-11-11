"""Cold production routes load their real chunks against an owned API."""
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from tests.browser_runtime import browser_app


@pytest.mark.browser
@pytest.mark.integration
async def test_all_production_routes_load_only_their_required_route_chunk(fresh_database_url,tmp_path):
    from playwright.async_api import async_playwright,expect
    backend=Path(__file__).resolve().parents[2]
    manifest_path=backend.parent/'frontend/dist/.vite/manifest.json'
    assert manifest_path.is_file(),'Run pnpm build before production-route acceptance'
    manifest=json.loads(manifest_path.read_text(encoding='utf-8'))
    directory=backend/'var/validation/s08-routes'
    routes={'workspace':('WorkspacePage','工作台'),'watchlist':('WatchlistPage','自选资产'),
        'research':('ResearchRunPage','Agent 研究'),'strategies':('StrategyPage','自动化策略'),
        'market':('MarketCanvasPage','市场行情'),'factors':('FactorMiningPage','因子挖掘工作台'),
        'backtests':('BacktestPage','版本回测'),'terminal':('TradingTerminalPage','交易终端'),
        'paper':('PaperTradingPage','Paper 执行与审计'),'runtime':('RuntimePage','运行与恢复')}
    async with browser_app(fresh_database_url,tmp_path,directory,production=True) as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            evidence=[]
            try:
                for route,(component,title) in routes.items():
                    context=await browser.new_context(viewport={'width':1440,'height':1100})
                    page=await context.new_page()
                    errors=[];failed_assets=[]
                    page.on('pageerror',lambda error:errors.append(str(error)))
                    page.on('response',lambda response:failed_assets.append(response.url) if '/assets/' in response.url and response.status>=400 else None)
                    async def proxy_api(request):
                        parsed=urlsplit(request.request.url)
                        await request.continue_(url=app.api_url+parsed.path+('?' + parsed.query if parsed.query else ''))
                    await page.route('**/v1/**',proxy_api)
                    await page.goto(app.web_url+'/'+route)
                    await expect(page.get_by_role('heading',name=title,exact=True)).to_be_visible()
                    loaded=await page.evaluate("performance.getEntriesByType('resource').map(item=>new URL(item.name).pathname.replace(/^\\//,''))")
                    expected=manifest['src/pages/'+component+'.tsx']['file']
                    assert expected in loaded,(route,expected,loaded)
                    other={manifest['src/pages/'+name+'.tsx']['file'] for name,_ in routes.values() if name!=component}
                    assert not other.intersection(loaded),(route,other.intersection(loaded))
                    assert not errors and not failed_assets,(route,errors,failed_assets)
                    evidence.append({'route':route,'loaded_js':[item for item in loaded if item.endswith('.js')],'page_errors':errors})
                    if route in {'workspace','paper'}:
                        await page.screenshot(path=str(directory/(route+'-production.png')),full_page=True)
                    await page.unroute_all(behavior='wait')
                    await context.close()
                (directory/'loaded-routes.json').write_text(json.dumps(evidence,ensure_ascii=False,indent=2),encoding='utf-8')
            finally:await browser.close()
