from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.trading_hub.adapters.brokers.paper.postgres_broker import PostgresPaperBroker
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce
from tests.market_consumer_support import bar


def intent(*,provider='parquet_replay',timeframe=CanonicalTimeframe.D1,stop=None):
    current=bar()
    quote=QuoteSnapshot(provider,current.instrument_id,timeframe,current.open,current.open_time-timedelta(days=1),'controlled-quote')
    return OrderIntent(current.instrument_id,AssetClass.EQUITY,OrderSide.BUY,OrderType.MARKET,Decimal('100'),
        None,stop,None,TimeInForce.DAY,quote,str(uuid4()))


@pytest.mark.integration
async def test_existing_orders_match_only_their_quote_provider_and_timeframe(fresh_database_url):
    import asyncpg
    broker=PostgresPaperBroker(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        good=await broker.submit(intent())
        other_source=await broker.submit(intent(provider='eastmoney_public'))
        other_timeframe=await broker.submit(intent(timeframe=CanonicalTimeframe.H1))
        await connection.execute('update trading.orders set submitted_at=$1',bar().open_time-timedelta(seconds=1))
        await connection.execute("""insert into trading.account_balances(account_id,currency,available_cash)
            values ('00000000-0000-0000-0000-000000000010','CNY',1000000)
            on conflict(account_id,currency) do update set available_cash=1000000""")
        assert await matcher.match_closed_bar(bar())==1
        states={str(row['order_id']):row['status'] for row in await connection.fetch('select order_id,status from trading.orders')}
        assert states[good.order_id]=='FILLED' and states[other_source.order_id]==states[other_timeframe.order_id]=='ACCEPTED'
        assert await connection.fetchval('select count(*) from trading.fills')==1
    finally:
        await connection.close()
        await matcher.close()
        await broker.close()


@pytest.mark.integration
async def test_protective_exit_uses_the_original_order_market_scope(fresh_database_url):
    import asyncpg
    broker=PostgresPaperBroker(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        await broker.submit(intent(stop=Decimal('9.8')))
        await connection.execute('update trading.orders set submitted_at=$1',bar().open_time-timedelta(seconds=1))
        await connection.execute("""insert into trading.account_balances(account_id,currency,available_cash)
            values ('00000000-0000-0000-0000-000000000010','CNY',1000000)
            on conflict(account_id,currency) do update set available_cash=1000000""")
        assert await matcher.match_closed_bar(bar())==1
        await connection.execute('update trading.protective_exit_rules set created_at=$1',bar().close_time)
        current=bar()
        next_bar=replace(current,open_time=current.open_time+timedelta(days=1),close_time=current.close_time+timedelta(days=1),
            open=Decimal('9.5'),high=Decimal('10'),low=Decimal('9'),close=Decimal('9.6'))
        assert await matcher.match_closed_bar(replace(next_bar,timeframe=CanonicalTimeframe.H1))==0
        assert await connection.fetchval('select net_quantity from trading.positions')==100
        assert await matcher.match_closed_bar(next_bar)==1
        assert await connection.fetchval('select net_quantity from trading.positions')==0
        assert await connection.fetchval('select state from trading.protective_exit_rules')=='TRIGGERED'
    finally:
        await connection.close()
        await matcher.close()
        await broker.close()
