from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.domain.data_use import DataUseDeniedError
from platforms.shared.kernel.errors import DataHubError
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
async def test_existing_orders_match_only_their_quote_provider_and_timeframe(fresh_database_url,paper_market):
    import asyncpg
    broker=PostgresPaperBroker(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        assert await matcher.match_closed_bar(paper_market.previous)==0
        good=await broker.submit(intent())
        for unsupported in (intent(provider='eastmoney_public'),intent(timeframe=CanonicalTimeframe.H1)):
            with pytest.raises(DataHubError):
                await broker.submit(unsupported)
        await connection.execute('update trading.orders set submitted_at=$1',bar().open_time-timedelta(seconds=1))
        assert await matcher.match_closed_bar(replace(bar(),timeframe=CanonicalTimeframe.H1))==0
        with pytest.raises(DataUseDeniedError):
            await matcher.match_closed_bar(replace(bar(),source=replace(bar().source,provider_id='eastmoney_public')))
        assert await connection.fetchval('select count(*) from trading.fills')==0
        assert await matcher.match_closed_bar(bar())==1
        states={str(row['order_id']):row['status'] for row in await connection.fetch('select order_id,status from trading.orders')}
        assert states=={good.order_id:'FILLED'}
        assert await connection.fetchval('select count(*) from trading.fills')==1
        assert await connection.fetchval('select sum(fee) from trading.fills')==5
    finally:
        await connection.close()
        await matcher.close()
        await broker.close()


@pytest.mark.integration
async def test_protective_exit_uses_the_original_order_market_scope(fresh_database_url,paper_market):
    import asyncpg
    broker=PostgresPaperBroker(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        await matcher.match_closed_bar(paper_market.previous)
        await broker.submit(intent(stop=Decimal('9.8')))
        await connection.execute('update trading.orders set submitted_at=$1',bar().open_time-timedelta(seconds=1))
        assert await matcher.match_closed_bar(bar())==1
        assert await connection.fetchval('select state from trading.protective_exit_rules')=='V1_ACTIVE'
        await connection.execute('update trading.protective_exit_rules set created_at=$1',bar().close_time)
        next_bar=paper_market.following
        assert await matcher.match_closed_bar(replace(next_bar,timeframe=CanonicalTimeframe.H1))==0
        assert await connection.fetchval('select net_quantity from trading.positions')==100
        assert await matcher.match_closed_bar(next_bar)==1
        assert await connection.fetchval('select net_quantity from trading.positions')==0
        assert await connection.fetchval('select state from trading.protective_exit_rules')=='TRIGGERED'
        assert await connection.fetchval("select count(*) from trading.order_intents where source_type='PROTECTION'")==1
        assert await connection.fetchval('select sum(fee) from trading.fills')==Decimal('10.47')
        assert await matcher.match_closed_bar(next_bar)==0
    finally:
        await connection.close()
        await matcher.close()
        await broker.close()
