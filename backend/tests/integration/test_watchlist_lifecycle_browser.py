"""Controlled display-only HTTP demonstrates watchlist chart cancellation."""
import asyncio
from datetime import datetime,timezone
import os
from pathlib import Path
from urllib.parse import urlsplit,parse_qs

import pytest

from tests.browser_runtime import browser_app
from tests.integration.test_terminal_lifecycle_browser import base_route,bars_response,instrument


@pytest.mark.browser
@pytest.mark.integration
async def test_watchlist_group_write_keeps_new_market_and_cancels_on_unmount(fresh_database_url, tmp_path):
    from playwright.async_api import async_playwright, expect, Error
    directory = Path(__file__).resolve().parents[2] / 'var/validation/s08-watchlist-writes'
    async with browser_app(fresh_database_url, tmp_path, directory) as app:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
            release = asyncio.Event()
            try:
                page = await browser.new_page(); started = asyncio.Event(); finished = asyncio.Event()
                reads = []; posts = []; failures = []; groups = []
                page.on('requestfailed', lambda request: failures.append(request.url))
                cn = {**instrument('600519'), 'group_id': None}
                us = {**instrument('AAPL'), 'instrument_id': 'EQUITY:US.NASDAQ:AAPL', 'venue_id': 'US.NASDAQ',
                    'display_name': 'CONTROLLED_US_ITEM', 'quote_currency': 'USD', 'group_id': None}
                async def handle(route):
                    path = urlsplit(route.request.url).path
                    if path == '/v1/watchlist/items':
                        reads.append(route.request.method); await route.fulfill(json={'items': [cn, us]}); return
                    if path == '/v1/watchlist/groups':
                        if route.request.method == 'POST':
                            body = route.request.post_data_json; posts.append(body); started.set(); await release.wait()
                            group = {'group_id': 'controlled-group-' + str(len(posts)), 'name': body['name'], 'market_scope': body['market_scope']}
                            groups.append(group)
                            try: await route.fulfill(json={'group': group, 'groups': groups})
                            except Error: pass
                            finally: finished.set()
                        else: await route.fulfill(json={'groups': groups})
                        return
                    if path == '/v1/market/bars':
                        value = bars_response(); value['bars'][0]['instrument_id'] = parse_qs(urlsplit(route.request.url).query)['instrument_id'][0]
                        await route.fulfill(json=value); return
                    await base_route(route)
                await page.route('**/v1/**', handle)
                await page.clock.set_fixed_time(datetime(2026, 11, 6, 2, 0, tzinfo=timezone.utc))
                await page.goto(app.web_url + '/watchlist')
                await expect(page.get_by_role('row').filter(has_text='600519.SH')).to_be_visible()
                await page.get_by_text('管理市场与板块',exact=True).click()
                await page.get_by_role('button', name='新建A 股板块', exact=True).click()
                await page.get_by_label('新板块名称').fill('CN_GROUP_PENDING')
                await page.get_by_role('button', name='保存', exact=True).click(); await asyncio.wait_for(started.wait(), 3)
                count = len(reads)
                await expect(page.get_by_role('button', name='刷新', exact=True)).to_be_disabled()
                await page.get_by_role('button', name='美股', exact=False).click()
                await expect(page.get_by_role('row').filter(has_text='CONTROLLED_US_ITEM')).to_be_visible()
                await page.wait_for_timeout(3300)
                assert len(reads) == count, 'Automatic list refresh overlapped an unconfirmed write'
                release.set(); await asyncio.wait_for(finished.wait(), 3)
                await expect(page.get_by_role('button', name='刷新', exact=True)).to_be_enabled()
                await expect(page.get_by_role('row').filter(has_text='CONTROLLED_US_ITEM')).to_be_visible()
                assert posts[0]['market_scope'] == 'CN_A_SHARE'
                started.clear(); release.clear(); finished.clear()
                await page.get_by_role('button', name='新建美股板块', exact=True).click()
                await page.get_by_label('新板块名称').fill('US_GROUP_PENDING')
                await page.get_by_role('button', name='保存', exact=True).click(); await asyncio.wait_for(started.wait(), 3)
                await page.get_by_role('link', name='工作台', exact=True).first.click()
                await page.get_by_role('heading', name='工作台', exact=True).wait_for()
                release.set(); await asyncio.wait_for(finished.wait(), 3)
                async with asyncio.timeout(3):
                    while not any(url.endswith('/v1/watchlist/groups') for url in failures): await asyncio.sleep(.05)
                assert len(posts) == 2 and posts[1]['market_scope'] == 'US_EQUITY'
                count = len(reads); await page.wait_for_timeout(3300)
                assert len(reads) == count
            finally:
                release.set(); await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_watchlist_cancels_pending_selection_and_serializes_slow_minute_chart(fresh_database_url,tmp_path):
    from playwright.async_api import async_playwright,expect,Error
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-watchlist-lifecycle'
    async with browser_app(fresh_database_url,tmp_path,directory) as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            release=asyncio.Event();auto_release=asyncio.Event()
            try:
                page=await browser.new_page();calls=[];errors=[];failed=[]
                page.on('pageerror',lambda error:errors.append(str(error)))
                page.on('requestfailed',lambda request:failed.append(request.url))
                selected_started=asyncio.Event();auto_started=asyncio.Event();pending_sent=asyncio.Event()
                async def handle(route):
                    parsed=urlsplit(route.request.url)
                    if parsed.path!='/v1/market/bars':await base_route(route);return
                    instrument=parse_qs(parsed.query)['instrument_id'][0];calls.append(instrument)
                    if instrument.endswith('600519'):
                        await route.fulfill(status=202,json={'state':'PENDING','retry_after_ms':4000,'message':'CONTROLLED_PENDING_519'})
                        pending_sent.set()
                        return
                    if calls.count(instrument)==1:selected_started.set();await release.wait()
                    else:auto_started.set();await auto_release.wait()
                    value=bars_response();value['bars'][0].update(open='222',high='223',low='221',close='222')
                    try:await route.fulfill(json=value)
                    except Error:pass
                await page.route('**/v1/**',handle)
                await page.clock.set_fixed_time(datetime(2026,11,6,2,0,tzinfo=timezone.utc))
                await page.goto(app.web_url+'/watchlist')
                assert not calls, 'Collapsed preview must not request hidden charts'
                await page.get_by_text('图表预览',exact=True).click()
                await page.get_by_label('自选预览周期').select_option('1m')
                await asyncio.wait_for(pending_sent.wait(),5)
                await expect(page.get_by_role('region',name='600519 当前分钟 K 线')).to_contain_text('正在读取真实行情')
                await page.get_by_role('row').filter(has_text='600518.SH').click()
                await asyncio.wait_for(selected_started.wait(),5)
                await page.evaluate("for(let i=0;i<10;i++)window.dispatchEvent(new Event('focus'))")
                await page.wait_for_timeout(4200)
                assert calls.count('EQUITY:CN.SSE:600519')==1,'Old collection retry survived selection change'
                assert calls.count('EQUITY:CN.SSE:600518')==1,'Live polling overlapped initial chart read'
                release.set()
                card=page.get_by_role('region',name='600518 当前分钟 K 线')
                await expect(card.locator('header small')).to_have_text('1 根')
                await expect(card).to_contain_text('222')
                await asyncio.wait_for(auto_started.wait(),8)
                await page.wait_for_timeout(3300)
                assert calls.count('EQUITY:CN.SSE:600518')==2,'Automatic minute cycles overlapped'
                await page.get_by_role('link',name='工作台',exact=True).click()
                await expect(page.get_by_role('heading',name='工作台',exact=True)).to_be_visible()
                auto_release.set()
                await page.wait_for_timeout(3300)
                assert calls.count('EQUITY:CN.SSE:600518')==2,'Unmount left chart polling alive'
                assert any('600518' in url for url in failed),'Unmount did not cancel the chart transport'
                assert not errors
                await page.unroute_all(behavior='wait')
            finally:
                release.set();auto_release.set()
                await browser.close()
