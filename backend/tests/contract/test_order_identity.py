import asyncio
from dataclasses import replace
from decimal import Decimal

import pytest

from platforms.shared.kernel.errors import TradingOrderValidationError
from platforms.trading_hub.adapters.brokers.paper.broker import PaperBroker
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce
from platforms.trading_hub.domain.order_identity import OrderIdentityConflict
from platforms.data_hub.domain.instrument import AssetClass
from tests.market_consumer_support import bar


def request(key):
    current=bar()
    quote=QuoteSnapshot(current.source.provider_id,current.instrument_id,current.timeframe,current.close,current.close_time,'controlled-quote')
    return OrderIntent(current.instrument_id,AssetClass.EQUITY,OrderSide.BUY,OrderType.MARKET,Decimal('100'),
        None,None,None,TimeInForce.DAY,quote,key)


async def test_memory_receipt_obeys_the_same_identity_and_concurrent_replay_contract():
    paper=PaperBroker()
    original=request('stable-memory-request')
    rows=await asyncio.gather(*(paper.submit(original) for _ in range(10)))
    assert len({row.order_id for row in rows})==1 and len(await paper.list_orders())==1
    changed_quote=replace(original,quantity=Decimal('100.000'),quote=replace(original.quote,price=Decimal('99')))
    assert await paper.existing(changed_quote)==rows[0]
    with pytest.raises(OrderIdentityConflict):
        await paper.submit(replace(original,quantity=Decimal('200')))
    generated=await paper.submit(request(None))
    assert generated.intent.client_order_id and generated.order_id!=rows[0].order_id


@pytest.mark.parametrize('key',['',' ','\0key','\ud800'])
async def test_invalid_order_identity_cannot_create_memory_receipt(key):
    paper=PaperBroker()
    with pytest.raises(TradingOrderValidationError):
        await paper.submit(request(key))
    assert await paper.list_orders()==[]
