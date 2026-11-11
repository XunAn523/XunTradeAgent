"""Real browser UI with explicitly controlled slow HTTP responses, no trades."""
import asyncio
from datetime import datetime,timezone
import os
from pathlib import Path
from urllib.parse import urlsplit,parse_qs

import pytest

from tests.browser_runtime import browser_app
from tests.market_consumer_support import bar


PROVIDER={'provider_id':'eastmoney_public','status':'ENABLED','source_kind':'CONTROLLED_UI_TEST',
    'quality_tier':'TEST','data_use':{'allowed_uses':['OBSERVE','ORDER_INTENT']},'asset_classes':['EQUITY'],
    'native_timeframes':['1m'],'derived_timeframes':[],'supported_data_kinds':['BAR','ORDER_BOOK'],'supports_instrument_search':True}


def instrument(symbol):
    return {'instrument_id':'EQUITY:CN.SSE:'+symbol,'provider_id':'eastmoney_public','symbol':symbol,'provider_symbol':symbol,
        'display_name':'CONTROLLED_UI_'+symbol,'asset_class':'EQUITY','venue_id':'CN.SSE','quote_currency':'CNY','volume_unit':'SHARE',
        'native_timeframes':['1m'],'derived_timeframes':[],'quote':None}


def order(name):
    return {'order_id':name,'broker_id':'paper','status':'ACCEPTED','instrument_id':'EQUITY:CN.SSE:600518',
        'side':'BUY','order_type':'MARKET','quantity':'100','stop_loss_price':None,'take_profit_price':None,
        'quote':{'price':'20','provider_id':'controlled','source_hash':'controlled'},'submitted_at':'2026-11-06T02:00:00Z','message':'CONTROLLED_UI_TEST'}


def bars_response():
    value=bar().to_dict();value.update(instrument_id='EQUITY:CN.SSE:600518',timeframe='1m')
    return {'bars':[value],'observed_at':'2026-11-06T02:00:00Z',
        'fetched_at':'2026-11-06T02:00:00Z','cache_status':'FRESH','freshness':'FRESH'}


async def base_route(route):
    path=urlsplit(route.request.url).path
    if path=='/v1/market/providers':value={'providers':[PROVIDER]}
    elif path=='/v1/watchlist/items':value={'items':[instrument('600519'),instrument('600518')]}
    elif path=='/v1/watchlist/groups':value={'groups':[]}
    elif path=='/v1/trading/connections':value={'connections':[{'connection_id':'controlled','broker_id':'paper',
        'display_name':'CONTROLLED_UI','execution_mode':'PAPER','state':'ENABLED'}]}
    elif path=='/v1/trading/connections/controlled/accounts':value={'accounts':[{'account_binding_id':name,
        'connection_id':'controlled','account_alias':name,'state':'ENABLED'} for name in ('account_a','account_b')]}
    elif path=='/v1/trading/orders':value={'orders':[]}
    elif path=='/v1/market/bars':value=bars_response()
    elif path=='/v1/market/order-book':value={'instrument_id':parse_qs(urlsplit(route.request.url).query)['instrument_id'][0],
        'asks':[],'bids':[],'observed_at':'2026-11-06T02:00:00Z','provider_latency_ms':1,'snapshot_status':'LIVE'}
    elif path=='/v1/market/instruments':value={'instruments':[]}
    else:await route.continue_();return
    await route.fulfill(json=value)


@pytest.mark.browser
@pytest.mark.integration
async def test_terminal_ignores_previous_account_response_and_cancels_it(fresh_database_url,tmp_path):
    from playwright.async_api import async_playwright,expect,Error
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-terminal-accounts'
    async with browser_app(fresh_database_url,tmp_path,directory) as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page();errors=[];failed=[]
                page.on('pageerror',lambda error:errors.append(str(error)))
                page.on('requestfailed',lambda request:failed.append(request.url))
                old_started=asyncio.Event();release=asyncio.Event();old_finished=asyncio.Event()
                post_started=asyncio.Event();post_release=asyncio.Event();post_finished=asyncio.Event();command_keys=[]
                async def handle(route):
                    parsed=urlsplit(route.request.url);query=parse_qs(parsed.query)
                    if parsed.path=='/v1/trading/orders':
                        if route.request.method=='POST':
                            command_keys.append(route.request.headers['idempotency-key'])
                            post_started.set();await post_release.wait()
                            try:await route.fulfill(json={'order':order('OLD_COMMAND_B')})
                            except Error:pass
                            finally:post_finished.set()
                        elif query.get('account_binding_id')==['account_a']:
                            old_started.set();await release.wait()
                            try:await route.fulfill(json={'orders':[order('OLD_ACCOUNT_A')]})
                            except Error:pass  # Expected transport cancellation.
                            finally:old_finished.set()
                        else:await route.fulfill(json={'orders':[order('CURRENT_ACCOUNT_B')]})
                    else:await base_route(route)
                await page.route('**/v1/**',handle)
                await page.goto(app.web_url+'/terminal')
                await page.get_by_label('选择交易连接',exact=True).select_option('controlled')
                await page.get_by_label('选择交易账户',exact=True).select_option('account_a')
                await asyncio.wait_for(old_started.wait(),5)
                await page.get_by_label('选择交易账户',exact=True).select_option('account_b')
                await expect(page.locator('.terminal-table').get_by_text('CURRENT_',exact=True)).to_be_visible()
                release.set();await asyncio.wait_for(old_finished.wait(),5)
                await expect(page.locator('.terminal-table')).not_to_contain_text('OLD_ACCO')
                assert any('account_a' in url for url in failed),'Superseded account request remained in flight'
                await page.locator('.terminal-symbol').filter(has_text='600518').click()
                await expect(page.get_by_role('button',name='BUY',exact=True)).to_be_enabled()
                await page.get_by_role('button',name='BUY',exact=True).click()
                await asyncio.wait_for(post_started.wait(),5)
                await page.get_by_label('选择交易账户',exact=True).select_option('account_a')
                await expect(page.locator('.terminal-table').get_by_text('OLD_ACCO',exact=True)).to_be_visible()
                post_release.set();await asyncio.wait_for(post_finished.wait(),5)
                await expect(page.locator('.terminal-table')).not_to_contain_text('OLD_COMM')
                pending=await page.evaluate("JSON.parse(sessionStorage.getItem('xuntradeagent.pending:/v1/trading/orders'))")
                assert len(pending)==1 and pending[0]['key']==command_keys[0],'Unknown acknowledgement lost its original command identity'
                assert not errors
                await page.screenshot(path=str(directory/'current-account.png'),full_page=True)
                await page.unroute_all(behavior='wait')
            finally:
                release.set();post_release.set()
                await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_terminal_slow_market_poll_is_serial_and_unmount_aborts_it(fresh_database_url,tmp_path):
    from playwright.async_api import async_playwright,expect,Error
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-terminal-polling'
    async with browser_app(fresh_database_url,tmp_path,directory) as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page();errors=[];failed=[];calls=[]
                page.on('pageerror',lambda error:errors.append(str(error)))
                page.on('requestfailed',lambda request:failed.append(request.url))
                first_started=asyncio.Event();release=asyncio.Event();second_started=asyncio.Event();second_release=asyncio.Event();third_started=asyncio.Event()
                async def handle(route):
                    parsed=urlsplit(route.request.url)
                    if parsed.path!='/v1/market/bars':await base_route(route);return
                    calls.append(route.request.url)
                    if len(calls)==1:first_started.set();await release.wait()
                    else:
                        second_started.set()
                        if len(calls)==3:third_started.set()
                        await second_release.wait()
                    try:await route.fulfill(json=bars_response())
                    except Error:pass
                await page.route('**/v1/**',handle)
                await page.clock.set_fixed_time(datetime(2026,11,6,2,0,tzinfo=timezone.utc))
                await page.goto(app.web_url+'/terminal')
                await page.locator('.terminal-symbol').filter(has_text='600518').click()
                await asyncio.wait_for(first_started.wait(),5)
                await page.evaluate("for(let i=0;i<10;i++)window.dispatchEvent(new Event('focus'))")
                await page.wait_for_timeout(3400)
                assert len(calls)==1,'Polling overlapped a slow initial request'
                release.set()
                await expect(page.locator('.terminal-dock__notice')).to_contain_text('已读取 1 根')
                await asyncio.wait_for(second_started.wait(),8)
                await page.evaluate("for(let i=0;i<10;i++)window.dispatchEvent(new Event('focus'))")
                await page.wait_for_timeout(3300)
                assert len(calls)==2,'Polling overlapped the previous automatic cycle'
                await page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,get:()=>true});document.dispatchEvent(new Event('visibilitychange'))")
                await page.wait_for_timeout(3300)
                assert len(calls)==2,'Hidden page continued polling'
                await page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,get:()=>false});document.dispatchEvent(new Event('visibilitychange'))")
                await asyncio.wait_for(third_started.wait(),5)
                await page.get_by_role('link',name='工作台',exact=True).click()
                await expect(page.get_by_role('heading',name='工作台',exact=True)).to_be_visible()
                second_release.set()
                await page.wait_for_timeout(3300)
                assert len(calls)==3,'Unmount left a market polling timer active'
                assert any('/v1/market/bars?' in url for url in failed),'Unmount did not cancel active HTTP'
                assert not errors
                await page.unroute_all(behavior='wait')
            finally:
                release.set();second_release.set()
                await browser.close()
