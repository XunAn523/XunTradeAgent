"""Actual Market page with controlled slow bars, depth and tape responses."""
import asyncio
from collections import Counter
from datetime import datetime,timezone
import os
from pathlib import Path
from urllib.parse import urlsplit,parse_qs

import pytest

from tests.browser_runtime import browser_app
from tests.integration.test_terminal_lifecycle_browser import base_route,bars_response,PROVIDER,instrument


@pytest.mark.browser
@pytest.mark.integration
async def test_market_cancels_old_resources_and_keeps_slow_timeframes_serial(fresh_database_url,tmp_path):
    from playwright.async_api import async_playwright,expect,Error
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-market-lifecycle'
    async with browser_app(fresh_database_url,tmp_path,directory) as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            old=asyncio.Event();initial=asyncio.Event();minute=asyncio.Event();automatic=asyncio.Event()
            try:
                page=await browser.new_page();calls=Counter();failed=[];errors=[]
                page.on('pageerror',lambda error:errors.append(str(error)))
                page.on('requestfailed',lambda request:failed.append(request.url))
                all_old=asyncio.Event();all_new=asyncio.Event();minute_started=asyncio.Event();auto_started=asyncio.Event()
                async def handle(route):
                    parsed=urlsplit(route.request.url)
                    if parsed.path=='/v1/market/providers':
                        await route.fulfill(json={'providers':[{**PROVIDER,'native_timeframes':['1m','1d'],
                            'supported_data_kinds':['BAR','ORDER_BOOK','TICK']}]});return
                    kind=parsed.path.rsplit('/',1)[-1]
                    if kind not in {'bars','order-book','trade-tape'}:await base_route(route);return
                    query=parse_qs(parsed.query);symbol=query['instrument_id'][0].rsplit(':',1)[-1]
                    timeframe=query.get('timeframe',['details'])[0];key=(symbol,kind,timeframe);calls[key]+=1
                    if symbol=='600519':
                        if sum(count for (value,_,_),count in calls.items() if value==symbol)>=3:all_old.set()
                        await old.wait()
                    elif timeframe=='1m':
                        if calls[key]==1:minute_started.set();await minute.wait()
                        else:auto_started.set();await automatic.wait()
                    else:
                        if all(calls[(symbol,resource,frame)]>=1 for resource,frame in [('bars','1d'),('order-book','details'),('trade-tape','details')]):all_new.set()
                        await initial.wait()
                    if kind=='bars':
                        value=bars_response();price='333' if timeframe=='1m' else '444'
                        value['bars'][0].update(instrument_id=query['instrument_id'][0],timeframe=timeframe,
                            open=price,high=str(int(price)+1),low=str(int(price)-1),close=price)
                    else:
                        price='111.11' if symbol=='600519' else '222.22'
                        value={'instrument_id':query['instrument_id'][0],'provider_id':'eastmoney_public',
                            'provider_schema_version':'controlled-ui','observed_at':'2026-11-06T02:00:00Z',
                            'fetched_at':'2026-11-06T02:00:00Z','provider_latency_ms':1,'snapshot_status':'LIVE'}
                        if kind=='order-book':value.update(asks=[{'level':1,'price':price,'quantity':'100'}],bids=[],last_price=price)
                        else:value['trades']=[{'sequence':1,'observed_at':'2026-11-06T02:00:00Z','price':price,'quantity':'100','side':'BUY'}]
                    try:await route.fulfill(json=value)
                    except Error:pass
                await page.route('**/v1/**',handle)
                await page.clock.set_fixed_time(datetime(2026,11,6,2,0,tzinfo=timezone.utc))
                await page.goto(app.web_url+'/market')
                await page.locator('.market-depth-tape-aside > summary').click()
                await page.locator('.market-quick-jump__item').filter(has_text='600519.SH').click()
                await asyncio.wait_for(all_old.wait(),5)
                await page.locator('.market-quick-jump__item').filter(has_text='600518.SH').click()
                await asyncio.wait_for(all_new.wait(),5)
                await page.evaluate("for(let i=0;i<10;i++)window.dispatchEvent(new Event('focus'))")
                await page.wait_for_timeout(3400)
                assert all(calls[('600518',kind,frame)]==1 for kind,frame in [('bars','1d'),('order-book','details'),('trade-tape','details')]),'Slow initial resources were superseded by polling'
                await page.get_by_role('button',name='1m',exact=True).click()
                await asyncio.wait_for(minute_started.wait(),5)
                await page.wait_for_timeout(3400)
                assert calls[('600518','bars','1m')]==1,'Minute polling overlapped the initial timeframe request'
                minute.set();initial.set();old.set()
                await expect(page.locator('.market-instrument-strip__quote strong')).to_have_text('333.00')
                await expect(page.get_by_role('region',name='实时盘口',exact=True)).to_contain_text('222.22')
                await expect(page.get_by_role('region',name='逐笔成交',exact=True)).to_contain_text('222.22')
                await expect(page.locator('.market-workspace')).not_to_contain_text('111.11')
                await expect(page.locator('.market-instrument-strip__quote strong')).not_to_have_text('444.00')
                assert sum('600519' in url for url in failed)>=3,'Old depth/tape/bars were not actually cancelled'
                await asyncio.wait_for(auto_started.wait(),8)
                await page.wait_for_timeout(3300)
                assert calls[('600518','bars','1m')]==2,'Automatic market cycles overlapped'
                await page.get_by_role('link',name='工作台',exact=True).click()
                await expect(page.get_by_role('heading',name='工作台',exact=True)).to_be_visible()
                automatic.set();await page.wait_for_timeout(3300)
                assert calls[('600518','bars','1m')]==2,'Unmount retained a market timer'
                assert not errors
                await page.unroute_all(behavior='wait')
            finally:
                old.set();initial.set();minute.set();automatic.set()
                await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_market_source_switch_cancels_catalog_and_url_waits_for_its_provider(fresh_database_url,tmp_path):
    from playwright.async_api import async_playwright,expect,Error
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-market-source'
    async with browser_app(fresh_database_url,tmp_path,directory) as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            release=asyncio.Event()
            try:
                page=await browser.new_page();errors=[];providers=[];provider_calls=0
                started=asyncio.Event();finished=asyncio.Event();failed=[]
                page.on('pageerror',lambda error:errors.append(str(error)))
                page.on('requestfailed',lambda request:failed.append(request.url))
                us={**instrument('TSLA'),'instrument_id':'EQUITY:US.NASDAQ:TSLA','provider_id':'tencent_us_public',
                    'venue_id':'US.NASDAQ','quote_currency':'USD'}
                async def handle(route):
                    nonlocal provider_calls
                    parsed=urlsplit(route.request.url);query=parse_qs(parsed.query)
                    if parsed.path=='/v1/market/providers':
                        provider_calls+=1
                        if provider_calls>1:await asyncio.sleep(.2)
                        await route.fulfill(json={'providers':[PROVIDER,{**PROVIDER,'provider_id':'tencent_us_public',
                            'supported_data_kinds':['BAR']}]})
                    elif parsed.path=='/v1/market/instruments':
                        provider=query['provider_id'][0];providers.append(provider)
                        if query.get('query')==['late'] and provider=='eastmoney_public':
                            started.set();await release.wait()
                            try:await route.fulfill(json={'instruments':[instrument('600519')]})
                            except Error:pass
                            finally:finished.set()
                        else:await route.fulfill(json={'instruments':[us if provider=='tencent_us_public' else instrument('600519')]})
                    elif parsed.path=='/v1/market/bars':
                        value=bars_response();value['bars'][0].update(instrument_id=query['instrument_id'][0],
                            timeframe=query['timeframe'][0],price_currency='USD' if query['provider_id']==['tencent_us_public'] else 'CNY')
                        await route.fulfill(json=value)
                    else:await base_route(route)
                await page.route('**/v1/**',handle)
                await page.goto(app.web_url+'/market')
                await page.get_by_label('搜索市场标的').fill('late')
                await page.get_by_role('button',name='搜索',exact=True).click()
                await asyncio.wait_for(started.wait(),5)
                await page.get_by_role('button',name='美股',exact=True).click()
                release.set();await asyncio.wait_for(finished.wait(),5)
                await page.wait_for_timeout(200)
                await expect(page.get_by_role('heading',name='搜索后展示市场行情',exact=True)).to_be_visible()
                assert any('query=late' in url for url in failed),'Old source catalog HTTP was not cancelled'
                await page.get_by_role('button',name='A 股',exact=True).click()
                await expect(page.get_by_label('选择当前市场分区兼容的数据源')).to_have_value('eastmoney_public')
                providers.clear()
                await page.evaluate("""() => {
                    history.pushState({},'', '/market?provider_id=tencent_us_public&instrument_id=EQUITY%3AUS.NASDAQ%3ATSLA&symbol=TSLA');
                    window.dispatchEvent(new PopStateEvent('popstate'));
                }""")
                await expect(page.locator('.market-instrument-strip code')).to_have_text('EQUITY:US.NASDAQ:TSLA')
                await expect(page.get_by_label('选择当前市场分区兼容的数据源')).to_have_value('tencent_us_public')
                assert providers and set(providers)=={'tencent_us_public'},'URL lookup ran against the previously selected provider'
                assert not errors
                await page.unroute_all(behavior='wait')
            finally:
                release.set();await browser.close()
