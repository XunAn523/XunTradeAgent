import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from apps.api.src.main import create_app
from platforms.data_hub.domain.data_use import DataUseDeniedError
from platforms.trading_hub.adapters.brokers.paper.postgres_broker import PostgresPaperBroker
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from tests.paper_ledger_support import ACCOUNT,versioned_order


@pytest.mark.integration
@pytest.mark.parametrize('operation',['accept','fill'])
async def test_account_lock_wait_cannot_outlive_current_source_permission(fresh_database_url,f1_fixture,operation):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    locker=await asyncpg.connect(fresh_database_url)
    broker=PostgresPaperBroker(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    bars=f1_fixture.bars
    try:
        await matcher.match_closed_bar(bars[0])
        original=await versioned_order(fresh_database_url,connection,bars[0])
        async with locker.transaction():
            await locker.fetchval('select account_id from trading.accounts where account_id=$1::uuid for update',ACCOUNT)
            await connection.execute("update market.data_profiles set effective_to=clock_timestamp()+interval '2 seconds' where provider_id='parquet_replay'")
            work=(broker.submit(replace(original.intent,client_order_id='expired-on-lock')) if operation=='accept'
                  else matcher.match_closed_bar(bars[1]))
            task=asyncio.create_task(work)
            await asyncio.sleep(.1)
            assert not task.done()
            await asyncio.sleep(2.1)
        with pytest.raises(DataUseDeniedError):
            await task
        assert await connection.fetchval('select count(*) from trading.orders')==1
        assert await connection.fetchval('select count(*) from trading.fills')==0
        assert await connection.fetchval('select count(*) from trading.paper_market_bars')==1
    finally:
        await broker.close(); await matcher.close(); await locker.close(); await connection.close()


@pytest.mark.integration
async def test_http_preview_explains_model_and_cancel_works_without_quotes_or_new_order_rights(fresh_database_url,paper_market,monkeypatch):
    monkeypatch.setenv('DATABASE_URL',fresh_database_url)
    monkeypatch.setenv('TRADING_STATE_BACKEND','postgres')
    app=create_app()
    body={'broker_id':'paper_simulator','provider_id':'parquet_replay','instrument_id':paper_market.current.instrument_id,
        'asset_class':'EQUITY','side':'BUY','order_type':'MARKET','quantity':'100','stop_loss_price':None,'quote_timeframe':'1d'}
    async with app.router.lifespan_context(app):
        query=AsyncMock(return_value=SimpleNamespace(bars=(paper_market.current,),observed_at=paper_market.current.close_time))
        monkeypatch.setattr(app.state.market_services.query_bars,'execute',query)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
            invalid=await client.post('/v1/trading/route-preview',json={**body,'quote_timeframe':'1h'})
            assert invalid.status_code==422
            preview=await client.post('/v1/trading/route-preview',json=body)
            assert preview.status_code==200,preview.text
            assert preview.json()['route_preview']['execution']['minimum_commission']=='5'
            assert (await client.get('/v1/trading/orders')).json()['orders']==[]
            created=await client.post('/v1/trading/orders',json=body,headers={'Idempotency-Key':'paper-management'})
            assert created.status_code==200,created.text
            order_id=created.json()['order']['order_id']
            pool=await app.state.trading_services.orders._brokers.create('paper_simulator')._get_pool()
            await pool.execute('update market.data_profiles set allow_order_intent=false,allow_paper=false')
            query.side_effect=AssertionError('cancel must not fetch or manufacture a quote')
            for _ in range(2):
                cancelled=await client.post(f'/v1/trading/orders/{order_id}/cancel')
                assert cancelled.status_code==200 and cancelled.json()['order']['status']=='CANCELLED'
            assert await pool.fetchval('select count(*) from trading.order_events')==2
            assert await pool.fetchval('select count(*) from trading.fills')==0
            assert await pool.fetchval('select available_cash from trading.account_balances')==1000000
