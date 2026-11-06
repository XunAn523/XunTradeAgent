"""Production versioned orders with an explicitly controlled test acceptance time."""
from decimal import Decimal
from uuid import uuid4

from platforms.data_hub.domain.instrument import AssetClass
from platforms.trading_hub.adapters.brokers.paper.postgres_broker import PostgresPaperBroker
from platforms.trading_hub.domain.execution_contracts import PAPER_STORAGE_BROKER_ID
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce

ACCOUNT='00000000-0000-0000-0000-000000000010'


async def versioned_order(database_url,connection,previous,*,quantity='100',side=OrderSide.BUY,tif=TimeInForce.DAY,
                          limit=None,stop=None,take=None):
    quote=QuoteSnapshot(previous.source.provider_id,previous.instrument_id,previous.timeframe,previous.close,previous.close_time,'controlled-quote')
    intent=OrderIntent(previous.instrument_id,AssetClass.EQUITY,side,OrderType.LIMIT if limit is not None else OrderType.MARKET,
        Decimal(quantity),Decimal(limit) if limit is not None else None,Decimal(stop) if stop is not None else None,
        Decimal(take) if take is not None else None,tif,quote,str(uuid4()))
    broker=PostgresPaperBroker(database_url)
    try:
        accepted=await broker.submit(intent)
    finally:
        await broker.close()
    # Only the controlled test clock is moved. Production acceptance already
    # froze the policy and stored the new broker identity transactionally.
    async with connection.transaction():
        await connection.execute('update trading.orders set submitted_at=$2 where order_id=$1::uuid',
            accepted.order_id,previous.close_time)
    return accepted


async def funding(connection,cash):
    await connection.execute("update trading.account_balances set available_cash=$2 where account_id=$1::uuid and currency='CNY'",ACCOUNT,Decimal(cash))
    await connection.execute("update trading.cash_ledger_entries set amount=$2 where account_id=$1::uuid and reference_type='ACCOUNT_OPENING'",ACCOUNT,Decimal(cash))


async def fill(ledger,connection,order,bar,previous):
    async with connection.transaction():
        return await ledger.fill_order(connection,order.order_id,bar,previous_close=previous.close)
