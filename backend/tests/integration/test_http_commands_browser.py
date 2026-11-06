"""Two different committed commands can both remain unknown across a reload."""
import os
from pathlib import Path

import pytest

from tests.browser_runtime import browser_app
from tests.integration.test_paper_strategy_bindings import bindings
from tests.market_consumer_support import bar


@pytest.mark.browser
@pytest.mark.integration
async def test_interleaved_unknown_commands_keep_both_original_keys_after_reload(bindings,fresh_database_url):
    from playwright.async_api import async_playwright
    b=bindings
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-http'
    async with browser_app(fresh_database_url,b.service.snapshots._artifact_store._root,directory) as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page()
                requests=[];committed=[]
                async def lose_ack(route):
                    if route.request.method!='POST':await route.continue_();return
                    requests.append(route.request.headers)
                    if len(requests)<=2:
                        response=await route.fetch()
                        assert response.status==202,await response.text()
                        committed.append((await response.json())['run']['run_id'])
                        await route.abort('connectionfailed')
                    else:await route.continue_()
                await page.route('**/v1/versioned-backtests',lose_ack)
                await page.goto(app.web_url+'/workspace')
                base={'mode':'USER_STRATEGY','resource_id':b.strategy_id,'revision':1,'snapshot_id':b.seed,'scope':'EXPLORATORY','initial_position':'0'}
                async def create(cash):
                    payload={**base,'execution':{'initial_cash':cash}}
                    return await page.evaluate('''async payload => {
                      const api=await import('/src/services/backtestApi.ts');
                      try{return {ok:true,...await api.createReplay(payload)}}
                      catch(error){return {ok:false,message:error.message}}
                    }''',payload)
                assert not (await create('1000'))['ok']
                # Upgrade the previously persisted single-command representation in place.
                await page.evaluate("""() => {
                  const name='xuntradeagent.pending:/v1/versioned-backtests';
                  const original=JSON.parse(sessionStorage.getItem(name))[0];
                  original.body=JSON.stringify(Object.fromEntries(Object.entries(JSON.parse(original.body)).reverse()));
                  sessionStorage.setItem(name,JSON.stringify(original));
                }""")
                await page.reload()
                assert not (await create('2000'))['ok']
                assert await b.connection.fetchval('select count(*) from trading.versioned_backtest_runs')==2
                await page.reload()
                first=await create('1000');second=await create('2000')
                assert first['ok'] and second['ok']
                assert [first['run']['run_id'],second['run']['run_id']]==committed
                assert await b.connection.fetchval('select count(*) from trading.versioned_backtest_runs')==2
                keys=[item['idempotency-key'] for item in requests]
                assert keys[0]==keys[2] and keys[1]==keys[3] and keys[0]!=keys[1]
                assert len({item['x-request-id'] for item in requests})==4
                assert await page.evaluate("sessionStorage.getItem('xuntradeagent.pending:/v1/versioned-backtests')") is None
                await page.unroute_all(behavior='wait')
            finally:await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_trading_client_retries_two_real_paper_orders_without_requoting_after_rights_revocation(paper_market,fresh_database_url,tmp_path,monkeypatch):
    import asyncpg
    from playwright.async_api import async_playwright
    monkeypatch.setenv('TRADING_STATE_BACKEND','postgres')
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-http-paper'
    connection=await asyncpg.connect(fresh_database_url)
    try:
        async with browser_app(fresh_database_url,tmp_path,directory,app_target='tests.http_fixture_app:app') as app:
            async with async_playwright() as playwright:
                browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
                try:
                    page=await browser.new_page();keys=[];original=[]
                    async def lose_ack(route):
                        if route.request.method!='POST':await route.continue_();return
                        keys.append(route.request.headers['idempotency-key'])
                        if len(keys)<=2:
                            response=await route.fetch();assert response.status==200,await response.text()
                            original.append((await response.json())['order'])
                            await route.abort('connectionfailed')
                        else:await route.continue_()
                    await page.route('**/v1/trading/orders',lose_ack)
                    await page.goto(app.web_url+'/workspace')
                    base={'broker_id':'paper_simulator','provider_id':'parquet_replay','instrument_id':bar().instrument_id,
                        'asset_class':'EQUITY','side':'BUY','order_type':'MARKET','stop_loss_price':None,'quote_timeframe':'1d','time_in_force':'GTC'}
                    async def submit(quantity):
                        return await page.evaluate('''async payload => {
                          const api=await import('/src/services/tradingApi.ts');
                          try{return {ok:true,...await api.submitTradingOrder(payload)}}
                          catch(error){return {ok:false,message:error.message}}
                        }''',{**base,'quantity':quantity})
                    assert not (await submit('100'))['ok'] and not (await submit('200'))['ok']
                    await connection.execute("update market.data_profiles set allow_order_intent=false where provider_id='parquet_replay'")
                    await page.reload()
                    for index,quantity in enumerate(('100','200')):
                        receipt=await submit(quantity)
                        assert receipt['ok'],receipt
                        # The order reader uses a different explanatory message; its financial receipt stays identical.
                        assert {key:value for key,value in receipt['order'].items() if key!='message'}=={key:value for key,value in original[index].items() if key!='message'}
                    assert keys[0]==keys[2] and keys[1]==keys[3] and keys[0]!=keys[1]
                    assert await connection.fetchval('select count(*) from trading.orders')==2
                    assert await connection.fetchval('select count(*) from trading.order_intents')==2
                    assert await connection.fetchval('select count(*) from trading.fills')==0
                    assert not (await submit('300'))['ok'],'A new order must still require current rights'
                    await page.unroute_all(behavior='wait')
                finally:await browser.close()
    finally:await connection.close()
