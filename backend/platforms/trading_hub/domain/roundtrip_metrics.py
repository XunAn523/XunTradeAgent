"""Execution quality for an initially flat, long-only DAY replay."""
from collections import Counter
from datetime import datetime
from decimal import Decimal, localcontext
import math
from zoneinfo import ZoneInfo

from platforms.trading_hub.domain.backtest import LIQUIDITY_AUDIT
from platforms.trading_hub.domain.execution import (
    Account, advance_session, apply_fill, number, rounded, validate_order_quantity,
)
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.trading_hub.domain.performance import performance_metrics, periods_per_year


VERSION = "execution-quality-v1"
_REJECTIONS = {
    "BAR_NOT_ELIGIBLE", "NO_CONFIRMED_LIQUIDITY", "PREVIOUS_CLOSE_REQUIRED",
    "OPEN_AT_UPPER_LIMIT", "OPEN_AT_LOWER_LIMIT", "LIMIT_NOT_REACHED",
    "SLIPPAGE_EXCEEDS_LIMIT", "PRICE_OUTSIDE_OBSERVED_RANGE", "CASH_LOT_OR_SETTLEMENT_CONSTRAINT",
}


def _require(condition):
    if not condition:
        raise ValueError("ROUNDTRIP_LEDGER_MISMATCH")


def _text(value):
    return format(value.normalize(), "f") if value else "0"


def _ratio(numerator, denominator):
    if not denominator or numerator is None:
        return None
    result = float(numerator / denominator)
    return result if math.isfinite(result) else None


def _attempts(trades, rejected, count):
    # The DAY replay emits at most one attempt per bar, after the first signal.
    indexed, reasons = {}, Counter()
    for fills, rows in ((True, trades), (False, rejected)):
        previous = 0
        for sequence, row in enumerate(rows, 1):
            index = row["index"]
            _require(type(index) is int and previous < index < count and index not in indexed)
            _require(row["side"] in {"BUY", "SELL"})
            previous = index
            if not fills:
                _require(row["reason"] in _REJECTIONS)
                reasons[row["reason"]] += 1
                indexed[index] = None
            else:
                _require(type(row["sequence"]) is int and row["sequence"] == sequence)
                indexed[index] = row
    return indexed, dict(sorted(reasons.items()))


def _liquidity(report, config):
    audited = "liquidity_audit" in report
    if audited:
        _require(report["liquidity_audit"] == LIQUIDITY_AUDIT)
    total, affected = Decimal(0), 0
    for filled, rows in ((True, report["trades"]), (False, report["rejected"])):
        for row in rows:
            if not audited:
                _require(not {"bar_volume", "liquidity_status", "liquidity_limited_quantity"}.intersection(row))
                continue
            requested = number(row["requested_quantity"])
            volume = None if row["bar_volume"] is None else number(row["bar_volume"])
            _require(requested > 0 and (volume is None or volume >= 0))
            if not filled and row["reason"] != "CASH_LOT_OR_SETTLEMENT_CONSTRAINT":
                reason = row["reason"]
                if reason != "BAR_NOT_ELIGIBLE":
                    _require((reason == "NO_CONFIRMED_LIQUIDITY") == (not volume))
                status = reason if reason in {"BAR_NOT_ELIGIBLE", "NO_CONFIRMED_LIQUIDITY"} else "PRICE_REJECTED"
                _require(row["liquidity_status"] == status and row["liquidity_limited_quantity"] is None)
                continue
            _require(volume and row["liquidity_status"] == "EVALUATED")
            capped = min(requested, config.maximum_order_quantity)
            eligible = min(capped, volume * config.maximum_volume_participation)
            cut = capped - eligible
            _require(row["liquidity_limited_quantity"] == str(cut))
            _require(not filled or number(row["quantity"]) <= eligible)
            total += cut
            affected += int(cut > 0)
    return (_text(total), affected) if audited else (None, None)


def _compute(report):
    metrics, observations = report["metrics"], report["observations"]
    trades, rejected, curve = report["trades"], report["rejected"], report["equity_curve"]
    config = ExecutionConfig.model_validate(report["execution_config"])
    _require(config.order_policy == "day-orders-sized-to-participation-v1")
    _require(3 <= len(curve) == len(observations) <= 50001)
    _require(type(metrics["trade_count"]) is int and metrics["trade_count"] == len(trades)
             and metrics["sample_count"] == len(curve) - 1)
    first = observations[0]
    if number(first["quantity"]) != 0:
        raise ValueError("ROUNDTRIP_LEDGER_INITIAL_POSITION_NOT_FLAT")
    initial = number(first["cash"])
    _require(first["phase"] == "INITIAL" and initial > 0 and number(first["equity"]) == initial)
    _require(float(initial) == curve[0] == metrics["initial_equity"])
    attempts, reasons = _attempts(trades, rejected, len(curve) - 1)
    liquidity_quantity, liquidity_orders = _liquidity(report, config)
    account = Account(initial)
    basis = fees = reduced = closed = Decimal(0)
    wins = losses = Decimal(0)
    partial = completed = winning = losing = streak = longest = 0
    shanghai = ZoneInfo("Asia/Shanghai")
    previous = datetime.fromisoformat(first["at"])
    _require(previous.utcoffset() is not None)
    for index, observation in enumerate(observations[1:]):
        at = datetime.fromisoformat(observation["at"])
        _require(observation["phase"] == "CLOSE" and previous < at)
        trade = attempts.get(index)
        if trade is not None:
            opened = datetime.fromisoformat(trade["execution_bar"])
            _require(previous <= opened < at)
            account = advance_session(account, opened.astimezone(shanghai).date().isoformat())
            quantity, requested = number(trade["quantity"]), number(trade["requested_quantity"])
            _require(requested >= quantity)
            if requested > quantity:
                _require(trade["quantity_policy"] == "REDUCED_BY_CONSTRAINT")
                reduced += requested - quantity
                partial += 1
            else:
                _require(trade["quantity_policy"] == "AS_REQUESTED")
            side = trade["side"]
            validate_order_quantity(side, quantity, account, config)
            before = account.quantity
            account, _, receipt = apply_fill(account, side=side, quantity=quantity,
                                              price=trade["price"], config=config)
            # Derive notional and fees from the execution profile, including
            # multiplier, per-order minimum commission, tax and settlement.
            for field, expected in receipt.items():
                if field != "side":
                    _require(number(trade[field]) == number(expected))
            fees += number(receipt["fees"])
            if side == "BUY":
                basis += number(receipt["notional"]) + number(receipt["fees"])
            elif account.quantity:
                # Carry the remaining weighted acquisition cost, including buy fees.
                basis = basis * account.quantity / before
            else:
                basis = Decimal(0)
                pnl = account.cash - initial - closed
                closed += pnl
                completed += 1
                if pnl > 0:
                    winning += 1
                    wins += pnl
                if pnl < 0:
                    losing += 1
                    losses -= pnl
                    streak += 1
                    longest = max(longest, streak)
                else:
                    streak = 0
        previous = at
        equity = number(observation["equity"])
        available = number(observation["available"])
        if trade is None and (config.market == "CN_MAIN_BOARD_DAILY" or not config.settlement_sessions):
            # The daily contract guarantees a new trading session on every bar.
            _require(available == account.quantity)
        _require(number(observation["cash"]) == account.cash
                 and number(observation["quantity"]) == account.quantity
                 and 0 <= available <= account.quantity
                 and (trade is None or available == account.available)
                 and (equity > account.cash if account.quantity else equity == account.cash)
                 and float(equity) == curve[index + 1])
    _require(number(report["final_cash"]) == account.cash
             and number(report["final_position"]) == account.quantity
             and number(report["final_available"]) == available
             and number(metrics["total_fees"]) == fees
             and metrics["final_equity"] == curve[-1]
             and metrics["net_profit"] == curve[-1] - curve[0])
    annual = periods_per_year(report["sampling"]["timeframe"],
                              annual_sessions=config.annual_trading_sessions,
                              session_minutes=config.session_minutes)
    _require(metrics["annual_periods"] == report["sampling"]["annual_periods"] == annual)
    risk = performance_metrics(curve, annual_periods=annual)
    # Round the remaining cost only once. The marked value never implies an exit.
    realized = account.cash - initial + rounded(basis, config.cash_precision)
    return {
        "version": VERSION, "completed_roundtrips": completed,
        "realized_net_profit": _text(realized), "unrealized_net_profit": _text(equity - initial - realized),
        "closed_net_profit": _text(closed), "ending_quantity": _text(account.quantity),
        "total_fees": _text(fees), "max_consecutive_losses": longest,
        "win_rate": _ratio(winning, completed),
        "payoff_ratio": _ratio(wins * losing, losses * winning),
        "profit_factor": _ratio(wins, losses),
        "max_drawdown": risk["max_drawdown"],
        "calmar_ratio": _ratio(risk["annual_return"], abs(risk["max_drawdown"])),
        "order_attempts": len(attempts), "filled_orders": len(trades),
        "full_fills": len(trades) - partial, "partial_fills": partial,
        "rejected_orders": len(rejected), "rejection_reasons": reasons,
        "order_fill_rate": _ratio(len(trades), len(attempts)),
        "constraint_reduced_quantity": _text(reduced),
        "liquidity_limited_quantity": liquidity_quantity,
        "liquidity_limited_orders": liquidity_orders,
    }


def roundtrip_metrics(report: dict) -> dict:
    """Recompute from the ledger, ignoring any earlier execution_quality summary."""
    try:
        with localcontext() as context:
            context.prec = 96
            return _compute(report)
    except (ArithmeticError, KeyError, IndexError, TypeError, ValueError) as error:
        if str(error).startswith("ROUNDTRIP_LEDGER_"):
            raise
        raise ValueError("ROUNDTRIP_LEDGER_MISMATCH") from error
