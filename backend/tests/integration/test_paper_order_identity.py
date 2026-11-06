"""The public order request owns identity; observed market quotes do not."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from apps.api.src.main import create_app
from platforms.shared.kernel.errors import DataHubError
from platforms.trading_hub.adapters.brokers.paper.postgres_broker import PostgresPaperBroker
from platforms.trading_hub.domain.models import OrderSide,TimeInForce
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from tests.integration.test_paper_fact_scope import intent
from tests.market_consumer_support import bar


@pytest.mark.integration
@pytest.mark.parametrize('change',['quantity','side','limit','stop','take','tif','provider','timeframe'])
async def test_conflicting_order_identity_cannot_reuse_old_receipt(fresh_database_url,paper_market,change):
    paper=PostgresPaperBroker(fresh_database_url)
    original=replace(intent(),client_order_id='stable-paper-request')
    changes={'quantity':{'quantity':Decimal('200')},'side':{'side':OrderSide.SELL},
        'limit':{'limit_price':Decimal('9.9')},'stop':{'stop_loss_price':Decimal('9.5')},
        'take':{'take_profit_price':Decimal('12')},'tif':{'time_in_force':TimeInForce.GTC},
        'provider':{'quote':replace(original.quote,provider_id='eastmoney_public')},
        'timeframe':{'quote':replace(original.quote,timeframe=CanonicalTimeframe.H1)}}
    try:
        first=await paper.submit(original)
        with pytest.raises(DataHubError) as conflict:
            await paper.submit(replace(original,**changes[change]))
        assert conflict.value.status_code==409
        pool=await paper._get_pool()
        assert await pool.fetchval('select count(*) from trading.orders')==1
        assert await pool.fetchval('select count(*) from core.outbox_events')==1
        assert (await paper.list_orders())[0].order_id==first.order_id
    finally:
        await paper.close()


@pytest.mark.integration
async def test_parallel_order_creation_has_one_intent_event_and_original_quote(fresh_database_url,paper_market):
    paper=PostgresPaperBroker(fresh_database_url)
    original=replace(intent(),client_order_id='parallel-paper-request')
    try:
        results=await asyncio.gather(*(paper.submit(replace(original,quote=replace(original.quote,
            price=Decimal('10')+Decimal(index)/100,observed_at=original.quote.observed_at+timedelta(minutes=index),source_hash=f'quote-{index}')))
            for index in range(10)))
        assert len({row.order_id for row in results})==1
        assert all(row.intent.quote==results[0].intent.quote for row in results)
        pool=await paper._get_pool()
        for table in ('order_intents','orders','order_events'):
            assert await pool.fetchval(f'select count(*) from trading.{table}')==1
        assert await pool.fetchval('select count(*) from core.outbox_events')==1
        await paper.close()
        paper=PostgresPaperBroker(fresh_database_url)
        retry=await paper.submit(replace(original,quantity=Decimal('100.0000'),quote=replace(original.quote,price=Decimal('11'))))
        assert retry.order_id==results[0].order_id and retry.intent.quote==results[0].intent.quote
    finally:
        await paper.close()


@pytest.mark.integration
async def test_legacy_order_without_hash_compares_original_fields_before_backfill(fresh_database_url,paper_market):
    import asyncpg
    paper=PostgresPaperBroker(fresh_database_url)
    original=replace(intent(),client_order_id='legacy-order-request')
    try:
        first=await paper.submit(original)
        pool=await paper._get_pool()
        for assignment in ('request_hash=null','request_hash_version=null'):
            with pytest.raises(asyncpg.CheckViolationError):
                await pool.execute('update trading.order_intents set '+assignment)
        await pool.execute('update trading.order_intents set request_hash=null,request_hash_version=null')
        with pytest.raises(DataHubError):
            await paper.submit(replace(original,quantity=Decimal('200')))
        assert await pool.fetchval('select request_hash from trading.order_intents') is None
        retry=await paper.submit(replace(original,quote=replace(original.quote,price=Decimal('11'))))
        assert retry.order_id==first.order_id and retry.intent.quote==first.intent.quote
        assert len(await pool.fetchval('select request_hash from trading.order_intents'))==64
        assert await pool.fetchval('select count(*) from trading.order_events')==1
    finally:
        await paper.close()


@pytest.mark.integration
async def test_http_retry_reads_receipt_before_quote_or_current_order_permission(fresh_database_url,paper_market,monkeypatch):
    monkeypatch.setenv('DATABASE_URL',fresh_database_url)
    monkeypatch.setenv('TRADING_STATE_BACKEND','postgres')
    app=create_app()
    body={'broker_id':'paper_simulator','provider_id':'parquet_replay','instrument_id':bar().instrument_id,
        'asset_class':'EQUITY','side':'BUY','order_type':'MARKET','quantity':'100','stop_loss_price':None,'quote_timeframe':'1d'}
    headers={'Idempotency-Key':'http-paper-retry'}
    async with app.router.lifespan_context(app):
        query=AsyncMock(return_value=SimpleNamespace(bars=(bar(),),observed_at=bar().close_time))
        monkeypatch.setattr(app.state.market_services.query_bars,'execute',query)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
            first=await client.post('/v1/trading/orders',json=body,headers=headers)
            assert first.status_code==200,first.text
            pool=await app.state.trading_services.orders._brokers.create('paper_simulator')._get_pool()
            await pool.execute("update market.data_profiles set allow_order_intent=false where provider_id='parquet_replay'")
            query.side_effect=AssertionError('receipt lookup must not fetch a new quote')
            retry=await client.post('/v1/trading/orders',json=body,headers=headers)
            assert retry.status_code==200 and retry.json()['order']['order_id']==first.json()['order']['order_id']
            assert retry.json()['order']['quote']==first.json()['order']['quote']
            conflict=await client.post('/v1/trading/orders',json={**body,'quantity':'200'},headers=headers)
            assert conflict.status_code==409
            query.side_effect=None
            denied=await client.post('/v1/trading/orders',json=body,headers={'Idempotency-Key':'new-denied-paper'})
            assert denied.status_code==403
            assert await pool.fetchval('select count(*) from trading.orders')==1


@pytest.mark.integration
async def test_suspended_account_can_read_receipt_but_cannot_accept_new_request(fresh_database_url,paper_market):
    paper=PostgresPaperBroker(fresh_database_url)
    original=replace(intent(),client_order_id='suspended-account-request')
    try:
        first=await paper.submit(original)
        pool=await paper._get_pool()
        await pool.execute("update trading.accounts set state='SUSPENDED'")
        assert (await paper.existing(original)).order_id==first.order_id
        with pytest.raises(DataHubError):
            await paper.submit(replace(original,client_order_id='new-suspended-request'))
        assert (await paper.list_orders())[0].order_id==first.order_id
    finally:
        await paper.close()
