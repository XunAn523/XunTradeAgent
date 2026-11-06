"""Pure cash/quantity ledger and conservative bar fills shared with Paper."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal, ROUND_HALF_UP, ROUND_FLOOR, ROUND_CEILING, localcontext, InvalidOperation

from platforms.trading_hub.domain.execution_contracts import ExecutionConfig


def number(value) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError("execution input is not numeric") from exc
    if (not result.is_finite() or abs(result) > Decimal("1e28")
            or (result and result.as_tuple().exponent < -18)):
        raise ValueError("execution input is non-finite or out of bounds")
    return result


def rounded(value: Decimal, step: Decimal, rounding=ROUND_HALF_UP) -> Decimal:
    with localcontext() as context:
        context.prec = 128
        return (value / step).to_integral_value(rounding=rounding) * step


def _notional(quantity: Decimal, price: Decimal, config: ExecutionConfig) -> Decimal:
    with localcontext() as context:
        context.prec = 128
        return rounded(quantity * price * config.contract_multiplier, config.cash_precision)


@dataclass(frozen=True)
class FeeProgress:
    notional: Decimal = Decimal(0)
    commission: Decimal = Decimal(0)
    tax: Decimal = Decimal(0)
    side: str = ""


@dataclass(frozen=True)
class Account:
    cash: Decimal
    quantity: Decimal = Decimal(0)
    available: Decimal = Decimal(0)
    unsettled: tuple[tuple[str, Decimal], ...] = ()
    session: str = ""

    def __post_init__(self):
        if (min(number(self.cash), number(self.quantity), number(self.available)) < 0
                or self.available > self.quantity
                or sum((number(quantity) for _, quantity in self.unsettled), Decimal(0)) != self.quantity - self.available):
            raise ValueError("account cash, quantity and settlement lots are inconsistent")
        if self.session:
            date.fromisoformat(self.session)
        for opened, quantity in self.unsettled:
            date.fromisoformat(opened)
            if quantity <= 0 or (self.session and opened > self.session):
                raise ValueError("invalid unsettled position lot")


def advance_session(account: Account, session: str) -> Account:
    date.fromisoformat(session)
    if account.session and session < account.session:
        raise ValueError("account session cannot move backwards")
    available = account.available
    pending = []
    for opened, quantity in account.unsettled:
        if opened < session:
            available += quantity
        else:
            pending.append((opened, quantity))
    return Account(account.cash, account.quantity, available, tuple(pending), session)


def incremental_fees(side: str, notional: Decimal, config: ExecutionConfig,
                     previous: FeeProgress = FeeProgress()) -> tuple[Decimal, FeeProgress]:
    if side not in {"BUY", "SELL"} or notional <= 0:
        raise ValueError("fees require BUY/SELL and positive notional")
    if previous.side and previous.side != side:
        raise ValueError("fee progress cannot be shared across order sides")
    with localcontext() as context:
        context.prec = 128
        cumulative = previous.notional + notional
        commission = rounded(max(config.minimum_commission, cumulative * config.commission_rate), config.cash_precision)
        tax = rounded(cumulative * config.sell_tax_rate, config.cash_precision) if side == "SELL" else Decimal(0)
        fee = commission - previous.commission + tax - previous.tax
    if fee < 0:
        raise ValueError("fee progress is incompatible with the active fee model")
    return fee, FeeProgress(cumulative, commission, tax, side)


def apply_fill(account: Account, *, side: str, quantity, price, config: ExecutionConfig,
               progress: FeeProgress = FeeProgress()) -> tuple[Account, FeeProgress, dict]:
    quantity, price = number(quantity), number(price)
    if quantity <= 0 or price <= 0 or side not in {"BUY", "SELL"}:
        raise ValueError("fill requires positive quantity/price and BUY/SELL")
    if config.market == "CN_MAIN_BOARD_DAILY" and quantity != quantity.to_integral_value():
        raise ValueError("CN stock fills require whole shares")
    if rounded(price, config.price_tick) != price:
        raise ValueError("fill price does not match the price tick")
    with localcontext() as context:
        context.prec = 128
        notional = _notional(quantity, price, config)
        fees, updated_progress = incremental_fees(side, notional, config, progress)
        if side == "BUY":
            if config.settlement_sessions and not account.session:
                raise ValueError("a trading session is required for unsettled buys")
            cash = account.cash - notional - fees
            if cash < 0:
                raise ValueError("INSUFFICIENT_CASH")
            available = account.available + (quantity if config.settlement_sessions == 0 else 0)
            pending = account.unsettled + (((account.session, quantity),) if config.settlement_sessions else ())
            updated = Account(cash, account.quantity + quantity, available, pending, account.session)
        else:
            if quantity > account.available or quantity > account.quantity:
                raise ValueError("INSUFFICIENT_AVAILABLE_QUANTITY")
            updated = Account(account.cash + notional - fees, account.quantity - quantity,
                              account.available - quantity, account.unsettled, account.session)
        receipt = {"side": side, "quantity": str(quantity), "price": str(price), "notional": str(notional),
                   "fees": str(fees), "cash_before": str(account.cash), "cash_after": str(updated.cash),
                   "quantity_before": str(account.quantity), "quantity_after": str(updated.quantity),
                   "available_after": str(updated.available)}
        return updated, updated_progress, receipt


def affordable_buy(cash: Decimal, wanted: Decimal, price: Decimal, config: ExecutionConfig,*,progress:FeeProgress=FeeProgress()) -> Decimal:
    lots = int(rounded(wanted, config.quantity_step, ROUND_FLOOR) / config.quantity_step)
    low, high, answer = 0, lots, 0
    while low <= high:
        middle = (low + high) // 2
        if middle == 0:
            affordable = True
        else:
            notional = _notional(Decimal(middle) * config.quantity_step, price, config)
            fee, _ = incremental_fees("BUY", notional, config,progress)
            affordable = notional + fee <= cash
        if affordable:
            answer, low = middle, middle + 1
        else:
            high = middle - 1
    return Decimal(answer) * config.quantity_step


def sellable_quantity(wanted: Decimal, account: Account, config: ExecutionConfig) -> Decimal:
    wanted = min(wanted, account.available, account.quantity)
    if wanted <= 0:
        return Decimal(0)
    whole = rounded(wanted, config.quantity_step, ROUND_FLOOR)
    odd = account.quantity % config.quantity_step
    with_odd = rounded(wanted - odd, config.quantity_step, ROUND_FLOOR) + odd if odd and wanted >= odd else Decimal(0)
    return max(whole, with_odd)


def can_settle_sell(cash:Decimal,quantity:Decimal,price:Decimal,config:ExecutionConfig,*,progress:FeeProgress=FeeProgress())->bool:
    notional=_notional(quantity,price,config)
    fees,_=incremental_fees('SELL',notional,config,progress)
    return cash+notional>=fees


def validate_order_quantity(side: str, quantity: Decimal, account: Account, config: ExecutionConfig) -> None:
    if quantity <= 0 or quantity > config.maximum_order_quantity:
        raise ValueError("order quantity is outside the supported range")
    if side == "BUY" and quantity % config.quantity_step:
        raise ValueError("buy order quantity does not match the buy lot")
    if side == "SELL" and quantity != sellable_quantity(quantity, account, config):
        raise ValueError("sell order quantity violates available quantity or odd-lot policy")
    if side not in {"BUY", "SELL"}:
        raise ValueError("unsupported order side")


def liquidity_quantity(desired: Decimal, bar: dict, config: ExecutionConfig) -> Decimal:
    volume = number(bar["volume"]) if bar.get("volume") is not None else Decimal(0)
    return min(desired, config.maximum_order_quantity, max(Decimal(0), volume * config.maximum_volume_participation))


def fill_price(*, side: str, order_type: str, bar: dict, config: ExecutionConfig,
               limit_price=None, previous_close=None, trigger_price=None) -> tuple[Decimal | None, str | None]:
    if side not in {"BUY", "SELL"} or order_type not in {"MARKET", "LIMIT"}:
        raise ValueError("unsupported order side or type")
    open_, high, low, close = (number(bar[name]) for name in ("open", "high", "low", "close"))
    if min(open_, high, low, close) <= 0 or low > min(open_, close) or high < max(open_, close):
        raise ValueError("invalid execution OHLC")
    if bar.get("is_closed") is not True or bar.get("halted", False):
        return None, "BAR_NOT_ELIGIBLE"
    if bar.get("volume") is None or number(bar["volume"]) <= 0:
        return None, "NO_CONFIRMED_LIQUIDITY"
    upper, lower = None, None
    if config.price_limit_rate is not None:
        if previous_close is None:
            return None, "PREVIOUS_CLOSE_REQUIRED"
        previous = number(previous_close)
        upper = rounded(previous * (1 + config.price_limit_rate), config.price_tick)
        lower = rounded(previous * (1 - config.price_limit_rate), config.price_tick)
        if side == "BUY" and open_ >= upper:
            return None, "OPEN_AT_UPPER_LIMIT"
        if side == "SELL" and open_ <= lower:
            return None, "OPEN_AT_LOWER_LIMIT"
    base = number(trigger_price) if trigger_price is not None else open_
    if trigger_price is not None and order_type != "MARKET":
        raise ValueError("protective trigger prices require market execution")
    limit = number(limit_price) if limit_price is not None else None
    if order_type == "LIMIT":
        if limit is None or limit <= 0:
            raise ValueError("LIMIT requires a positive limit price")
        if (side == "BUY" and low > limit) or (side == "SELL" and high < limit):
            return None, "LIMIT_NOT_REACHED"
        base = min(open_, limit) if side == "BUY" else max(open_, limit)
    adverse = base * (1 + (config.slippage_bps / 10000) * (1 if side == "BUY" else -1))
    price = rounded(adverse, config.price_tick, ROUND_CEILING if side == "BUY" else ROUND_FLOOR)
    if limit is not None and order_type == "LIMIT" and ((side == "BUY" and price > limit) or (side == "SELL" and price < limit)):
        return None, "SLIPPAGE_EXCEEDS_LIMIT"
    if price < low or price > high or (upper is not None and (price > upper or price < lower)):
        return None, "PRICE_OUTSIDE_OBSERVED_RANGE"
    return price, None


def protective_exit(*, bar: dict, stop_loss=None, take_profit=None) -> tuple[Decimal | None, str | None]:
    """Long-only protection; known opening gaps precede intrabar stop-first."""
    open_, high, low = (number(bar[name]) for name in ("open", "high", "low"))
    stop = number(stop_loss) if stop_loss is not None else None
    take = number(take_profit) if take_profit is not None else None
    if stop is not None and open_ <= stop:
        return open_, "STOP_GAP"
    if take is not None and open_ >= take:
        return open_, "TAKE_PROFIT_GAP"
    if stop is not None and low <= stop:
        return stop, "STOP_LOSS"
    if take is not None and high >= take:
        return take, "TAKE_PROFIT"
    return None, None
