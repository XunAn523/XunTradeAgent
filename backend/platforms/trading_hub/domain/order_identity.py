"""Identity of the user-controlled order, separate from a server quote observation."""
from decimal import localcontext
import hashlib
import json

from platforms.shared.kernel.errors import DataHubError,TradingOrderValidationError
from platforms.trading_hub.domain.execution import number

ORDER_REQUEST_VERSION='paper-order-request-v1'


class OrderIdentityConflict(DataHubError):
    code='TRADING_IDEMPOTENCY_CONFLICT'
    status_code=409


def portable(value,maximum):
    if not isinstance(value,str) or not value.strip() or len(value)>maximum or '\0' in value:
        raise TradingOrderValidationError('order identity strings are empty or out of bounds')
    try:
        value.encode('utf-8')
    except UnicodeEncodeError as exc:
        raise TradingOrderValidationError('order identity requires valid UTF-8') from exc
    return value


def client_key(value):
    return portable(value,160)


def order_request_hash(intent,*,source_type='MANUAL',source_id=None):
    def numeric(value):
        if value is None:
            return None
        try:
            quantity=number(value)
            if quantity<=0:
                raise ValueError('order values must be positive')
        except ValueError as exc:
            raise TradingOrderValidationError('order numeric input is outside the supported range') from exc
        with localcontext() as context:
            context.prec=128
            return format(quantity.normalize(),'f')
    instrument=portable(intent.instrument_id,160)
    if intent.quote.instrument_id!=instrument or intent.asset_class.value!=instrument.split(':',1)[0]:
        raise TradingOrderValidationError('order instrument and quote scope do not match')
    if source_type not in {'MANUAL','AGENT','STRATEGY','PROTECTION','QUANT_STRATEGY'}:
        raise TradingOrderValidationError('unknown order source type')
    material={'version':ORDER_REQUEST_VERSION,'source_type':source_type,
        'source_id':portable(source_id,512) if source_id is not None else None,
        'instrument_id':instrument,'asset_class':intent.asset_class.value,'side':intent.side.value,
        'order_type':intent.order_type.value,'quantity':numeric(intent.quantity),
        'limit_price':numeric(intent.limit_price),'stop_loss_price':numeric(intent.stop_loss_price),
        'take_profit_price':numeric(intent.take_profit_price),'time_in_force':intent.time_in_force.value,
        'provider_id':portable(intent.quote.provider_id,80),'quote_timeframe':intent.quote.timeframe.value}
    # price, observed_at and source_hash are server observations. An identical
    # POST must retrieve its original receipt after those observations change.
    return hashlib.sha256(json.dumps(material,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
