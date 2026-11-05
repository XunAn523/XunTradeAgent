"""Versioned long-only replay over verified daily sessions."""
from datetime import datetime
from decimal import Decimal, ROUND_FLOOR
from zoneinfo import ZoneInfo
import re

from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.trading_hub.domain.execution import (
    Account, number, rounded, advance_session, apply_fill, affordable_buy,
    sellable_quantity, validate_order_quantity, fill_price, protective_exit,
    liquidity_quantity,
)
from platforms.trading_hub.domain.performance import performance_metrics, periods_per_year


BACKTEST_VERSION = "cash-equity-backtest-v1"


def replay(bars: tuple[dict, ...], targets: list[float | None], *, config: ExecutionConfig,
           initial_cash=None, initial_position=0, expected_opens: list[str] | None = None,
           stop_loss=None, take_profit=None, order_type="MARKET", limit_price=None) -> dict:
    if len(bars) < 2 or len(targets) != len(bars) or len(bars) > 50000:
        raise ValueError("backtest requires 2 to 50000 bars and matching target exposures")
    opens = [datetime.fromisoformat(str(bar["open_time"])) for bar in bars]
    closes = [datetime.fromisoformat(str(bar["close_time"])) for bar in bars]
    if (any(value.tzinfo is None for value in opens + closes)
            or any(open_ >= close for open_, close in zip(opens, closes))
            or any(a >= b for a, b in zip(opens, opens[1:]))
            or any(close > following for close, following in zip(closes, opens[1:]))):
        raise ValueError("invalid decision and execution timeline")
    if any(bar.get("is_closed") is not True for bar in bars):
        raise ValueError("only closed bars may enter the replay")
    if any(bar.get("quality_status") != "AVAILABLE" for bar in bars):
        raise ValueError("backtest requires AVAILABLE quality for each bar")
    for bar in bars:
        open_, high, low, close = (number(bar[name]) for name in ("open", "high", "low", "close"))
        if min(open_, high, low, close) <= 0 or low > min(open_, close) or high < max(open_, close):
            raise ValueError("invalid execution OHLC")
    for target in targets:
        if target is not None and not 0 <= number(target) <= 1:
            raise ValueError("cash-equity replay supports target exposures in [0,1]")
    if expected_opens is not None:
        expected = [datetime.fromisoformat(value) for value in expected_opens]
        if expected != opens:
            raise ValueError("CALENDAR_GAP_OR_SCOPE_MISMATCH")
    elif config.market == "CN_MAIN_BOARD_DAILY":
        raise ValueError("VERIFIED_CALENDAR_REQUIRED")
    sessions = [value.astimezone(ZoneInfo("Asia/Shanghai")).date().isoformat() for value in opens]
    if config.market == "CN_MAIN_BOARD_DAILY":
        if len(set(sessions)) != len(sessions) or any(bar.get("timeframe") != "1d" for bar in bars):
            raise ValueError("CN main-board replay currently requires one daily bar per verified session")
        if any(not re.fullmatch(r"EQUITY:CN\.SSE:(600|601|603|605)\d{3}", str(bar.get("instrument_id", ""))) for bar in bars):
            raise ValueError("unsupported instrument for the initial SSE normal main-board model")
        for previous, current in zip(bars, bars[1:]):
            lower = rounded(number(previous["close"]) * (1-config.price_limit_rate), config.price_tick)
            upper = rounded(number(previous["close"]) * (1+config.price_limit_rate), config.price_tick)
            if number(current["low"]) < lower or number(current["high"]) > upper:
                raise ValueError("BAR_OUTSIDE_DECLARED_PRICE_BANDS")
    cash = number(config.initial_cash if initial_cash is None else initial_cash)
    quantity = number(initial_position)
    if quantity < 0:
        raise ValueError("cash-equity replay does not support short initial positions")
    account = Account(cash, quantity, quantity)
    initial_equity = cash + quantity * number(bars[0]["open"]) * config.contract_multiplier
    if initial_equity <= 0:
        raise ValueError("initial equity must be positive")
    equity = [float(initial_equity)]
    observations = [{"at": opens[0].isoformat(), "phase": "INITIAL", "equity": str(initial_equity),
                     "cash": str(cash), "quantity": str(quantity)}]
    trades, rejected = [], []
    total_notional, total_fees = Decimal(0), Decimal(0)
    last_entry = -1
    for index, bar in enumerate(bars):
        account = advance_session(account, sessions[index])
        exit_price, exit_reason = (None, None)
        if account.quantity and index > last_entry:
            exit_price, exit_reason = protective_exit(bar=bar, stop_loss=stop_loss, take_profit=take_profit)
        handled_protection = exit_price is not None
        if handled_protection:
            desired, side = account.quantity, "SELL"
        elif index and targets[index-1] is not None:
            exposure = number(targets[index-1])
            if exposure < 0 or exposure > 1:
                raise ValueError("cash-equity replay supports target exposures in [0,1]")
            before = account.cash + account.quantity * number(bar["open"]) * config.contract_multiplier
            desired_position = rounded(exposure * before / (number(bar["open"]) * config.contract_multiplier), config.quantity_step, ROUND_FLOOR)
            delta = desired_position - account.quantity
            desired, side = abs(delta), "BUY" if delta > 0 else "SELL"
        else:
            desired, side = Decimal(0), "BUY"
        if desired:
            requested_quantity = desired
            previous_close = bars[index-1]["close"] if index else None
            price, reason = fill_price(side=side, order_type="MARKET" if handled_protection else order_type,
                limit_price=None if handled_protection else limit_price, trigger_price=exit_price,
                previous_close=previous_close, bar=bar, config=config)
            desired = liquidity_quantity(desired, bar, config)
            if price is not None:
                quantity = affordable_buy(account.cash, desired, price, config) if side == "BUY" else sellable_quantity(desired, account, config)
                if quantity:
                    validate_order_quantity(side, quantity, account, config)
                    account, _, receipt = apply_fill(account, side=side, quantity=quantity, price=price, config=config)
                    trades.append({**receipt, "index": index, "signal_index": index-1 if not handled_protection else None,
                        "requested_quantity": str(requested_quantity),
                        "target_exposure": 0 if handled_protection else targets[index-1],
                        "quantity_policy": "REDUCED_BY_CONSTRAINT" if quantity < requested_quantity else "AS_REQUESTED",
                        "execution_at": bar["open_time"] if not handled_protection or exit_reason.endswith("GAP") else None,
                        "execution_bar": bar["open_time"], "timing": "OPEN" if not handled_protection or exit_reason.endswith("GAP") else "INTRABAR_UNORDERED",
                        "reason": exit_reason or "TARGET_EXPOSURE", "sequence": len(trades)+1})
                    total_notional += number(receipt["notional"])
                    total_fees += number(receipt["fees"])
                    if side == "BUY":
                        last_entry = index
                else:
                    rejected.append({"index": index, "reason": "CASH_LOT_OR_SETTLEMENT_CONSTRAINT", "side": side})
            else:
                rejected.append({"index": index, "reason": reason, "side": side})
        marked = account.cash + account.quantity * number(bar["close"]) * config.contract_multiplier
        equity.append(float(marked))
        observations.append({"at": closes[index].isoformat(), "phase": "CLOSE", "equity": str(marked),
                             "cash": str(account.cash), "quantity": str(account.quantity), "available": str(account.available)})
    annual = periods_per_year("1d", annual_sessions=config.annual_trading_sessions, session_minutes=240)
    metrics = performance_metrics(equity, annual_periods=annual, turnover=float(total_notional / initial_equity))
    return {"engine_version": BACKTEST_VERSION, "execution_config": config.model_dump(mode="json"),
        "metrics": {**metrics, "initial_equity": float(initial_equity), "final_equity": equity[-1],
                    "net_profit": equity[-1]-float(initial_equity), "trade_count": len(trades), "total_fees": str(total_fees)},
        "equity_curve": equity, "observations": observations, "trades": trades, "rejected": rejected,
        "final_cash": str(account.cash), "final_position": str(account.quantity), "final_available": str(account.available),
        "initial_position_policy": "initial quantity is settled at first session open",
        "sampling": {"timeframe": "1d", "annual_periods": annual, "initial_equity_anchor": True}}
