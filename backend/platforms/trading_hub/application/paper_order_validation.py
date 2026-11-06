from platforms.shared.kernel.errors import TradingOrderValidationError
from platforms.trading_hub.domain.execution import number,rounded


def validate_paper_order(intent,config):
    """The persistent model accepts long-only daily cash-equity instructions."""
    try:
        quantity=number(intent.quantity)
        quote=number(intent.quote.price)
        if (quantity<=0 or quantity>config.maximum_order_quantity or quantity!=quantity.to_integral_value()
                or (intent.side.value=='BUY' and quantity%config.quantity_step) or quote<=0
                or intent.quote.observed_at.tzinfo is None):
            raise ValueError('unsupported quantity or quote')
        for value in (intent.limit_price,intent.stop_loss_price,intent.take_profit_price):
            if value is not None and (number(value)<=0 or rounded(number(value),config.price_tick)!=number(value)):
                raise ValueError('price does not match the tick')
        if intent.order_type.value=='LIMIT' and intent.limit_price is None:
            raise ValueError('LIMIT requires a price')
        if intent.side.value=='SELL' and (intent.stop_loss_price is not None or intent.take_profit_price is not None):
            raise ValueError('long-only exits cannot create short position protection')
        if intent.stop_loss_price is not None and intent.stop_loss_price>=quote:
            raise ValueError('BUY stop loss must be below the quote')
        if intent.take_profit_price is not None and intent.take_profit_price<=quote:
            raise ValueError('BUY take profit must be above the quote')
    except ValueError as exc:
        raise TradingOrderValidationError(str(exc)) from exc
