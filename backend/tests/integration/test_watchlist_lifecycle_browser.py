"""Controlled display-only HTTP demonstrates watchlist chart cancellation."""
import asyncio
from datetime import datetime,timezone
import os
from pathlib import Path
from urllib.parse import urlsplit,parse_qs

import pytest

from tests.browser_runtime import browser_app
from tests.integration.test_terminal_lifecycle_browser import base_route,bars_response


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
                await page.locator('a[href="/workspace"]').click()
                await expect(page.get_by_role('heading',name='总览',exact=True)).to_be_visible()
                auto_release.set()
                await page.wait_for_timeout(3300)
                assert calls.count('EQUITY:CN.SSE:600518')==2,'Unmount left chart polling alive'
                assert any('600518' in url for url in failed),'Unmount did not cancel the chart transport'
                assert not errors
                await page.unroute_all(behavior='wait')
            finally:
                release.set();auto_release.set()
                await browser.close()
