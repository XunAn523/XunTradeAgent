"""One historical SQL-to-intent mapping for receipts and versioned execution."""
from datetime import datetime
from decimal import Decimal
import json

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce


def intent_from_record(record):
    value=record['quote_snapshot']
    quote=json.loads(value) if isinstance(value,str) else value
    return OrderIntent(instrument_id=record['instrument_id'],asset_class=AssetClass(record['instrument_id'].split(':',1)[0]),
        side=OrderSide(record['side']),order_type=OrderType(record['order_type']),quantity=Decimal(str(record['quantity'])),
        limit_price=Decimal(str(record['limit_price'])) if record['limit_price'] is not None else None,
        stop_loss_price=Decimal(str(record['stop_loss_price'])) if record['stop_loss_price'] is not None else None,
        take_profit_price=Decimal(str(record['take_profit_price'])) if record['take_profit_price'] is not None else None,
        time_in_force=TimeInForce(record['time_in_force']),client_order_id=record['client_order_id'],
        quote=QuoteSnapshot(quote['provider_id'],quote['instrument_id'],CanonicalTimeframe(quote['timeframe']),
            Decimal(quote['price']),datetime.fromisoformat(quote['observed_at']),quote['source_hash']))
