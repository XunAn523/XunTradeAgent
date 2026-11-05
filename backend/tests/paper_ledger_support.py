"""Explicit versioned-order fixtures while production broker cutover is pending."""
from dataclasses import replace
from decimal import Decimal
import json
from uuid import uuid4

from platforms.data_hub.domain.instrument import AssetClass
from platforms.trading_hub.adapters.brokers.paper.postgres_broker import PostgresPaperBroker
from platforms.trading_hub.application.paper_execution_context import freeze_paper_context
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
    # This is controlled new-order setup, not an application migration of
    # historical open orders. The application broker is wired in a later batch.
    async with connection.transaction():
        frozen=await freeze_paper_context(connection,ACCOUNT,intent)
        await connection.execute("""update trading.order_intents set execution_profile_revision=$2,execution_config=$3::jsonb,
            execution_config_hash=$4,execution_context=$5::jsonb,execution_context_hash=$6 where order_intent_id=
            (select order_intent_id from trading.orders where order_id=$1::uuid)""",accepted.order_id,frozen['revision'],
            json.dumps(frozen['configuration']),frozen['configuration_hash'],json.dumps(frozen['context']),frozen['context_hash'])
        await connection.execute('update trading.orders set broker_id=$2,submitted_at=$3 where order_id=$1::uuid',
            accepted.order_id,PAPER_STORAGE_BROKER_ID,previous.close_time)
    return accepted


async def funding(connection,cash):
    await connection.execute("update trading.account_balances set available_cash=$2 where account_id=$1::uuid and currency='CNY'",ACCOUNT,Decimal(cash))
    await connection.execute("update trading.cash_ledger_entries set amount=$2 where account_id=$1::uuid and reference_type='ACCOUNT_OPENING'",ACCOUNT,Decimal(cash))


async def fill(ledger,connection,order,bar,previous):
    async with connection.transaction():
        return await ledger.fill_order(connection,order.order_id,bar,previous_close=previous.close)
