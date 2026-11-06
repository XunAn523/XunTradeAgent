"""Frozen legacy research mathematics, without storage, clocks or workers.

These zero-cost formulas preserve historical compatibility. Formal F1 search,
independent validation and versioned market execution use their own domains.
"""
from __future__ import annotations

import hashlib
import math
from decimal import Decimal
from typing import Any

from platforms.data_hub.domain.timeframe import CanonicalTimeframe


class ResearchEngineUnavailableError(Exception):
    """A legacy engine cannot execute under this compatibility contract."""


def _ema(values: list[float], span: int) -> list[float]:
    alpha = 2.0 / (span + 1.0)
    out: list[float] = []
    current = values[0]
    for value in values:
        current = alpha * value + (1.0 - alpha) * current
        out.append(current)
    return out


def _metrics(positions: list[float], closes: list[float]) -> tuple[dict[str, float], list[float], list[dict[str, Any]]]:
    pnl: list[float] = [0.0]
    equity: list[float] = [1.0]
    trades: list[dict[str, Any]] = []
    previous_direction = 0
    for index in range(1, len(closes)):
        ret = closes[index] / closes[index - 1] - 1.0
        value = positions[index - 1] * ret
        pnl.append(value)
        equity.append(equity[-1] * (1.0 + value))
        direction = 1 if positions[index - 1] > 0.05 else -1 if positions[index - 1] < -0.05 else 0
        if direction != previous_direction:
            trades.append({"index": index, "direction": "LONG" if direction > 0 else "SHORT" if direction < 0 else "FLAT", "price": closes[index], "exposure": round(positions[index - 1], 4)})
            previous_direction = direction
    mean = sum(pnl) / max(len(pnl), 1)
    variance = sum((item - mean) ** 2 for item in pnl) / max(len(pnl) - 1, 1)
    deviation = math.sqrt(variance)
    downside = math.sqrt(sum(min(item, 0.0) ** 2 for item in pnl) / max(len(pnl), 1))
    peak = equity[0]
    max_drawdown = 0.0
    for point in equity:
        peak = max(peak, point)
        max_drawdown = min(max_drawdown, point / peak - 1.0)
    turnover = sum(abs(positions[i] - positions[i - 1]) for i in range(1, len(positions))) / max(len(positions) - 1, 1)
    return ({
        "total_return": round(equity[-1] - 1.0, 6),
        "sharpe": round((mean / deviation * math.sqrt(252)) if deviation > 1e-12 else 0.0, 4),
        "sortino": round((mean / downside * math.sqrt(252)) if downside > 1e-12 else 0.0, 4),
        "max_drawdown": round(max_drawdown, 6),
        "turnover": round(turnover, 6),
    }, equity, trades)


def replay_ohlc_backtest(
    *,
    bars: tuple[dict[str, Any], ...],
    positions: list[float],
    initial_cash: float,
    initial_position: float,
) -> dict[str, Any]:
    """Replay target exposures as cash and units, without look-ahead.

    The factor computed from bar *t* is only executed at bar *t+1*'s open.
    ``initial_position`` is a quantity of the selected instrument and is
    marked at the first bar's open.  This deliberately keeps the fill model
    simple and auditable until market-specific lot, margin, fee and slippage
    adapters are enabled.
    """
    if len(bars) < 2 or len(positions) != len(bars):
        raise ValueError("backtest requires matching closed bars and target exposures")
    if initial_cash < 0:
        raise ValueError("initial_cash must be non-negative")

    first_open = float(Decimal(str(bars[0]["open"])))
    if first_open <= 0:
        raise ValueError("the first bar open must be positive")
    cash = float(initial_cash)
    quantity = float(initial_position)
    initial_equity = cash + quantity * first_open
    if initial_equity <= 0:
        raise ValueError("initial cash and initial position must produce positive equity")

    first_close = float(Decimal(str(bars[0]["close"])))
    equity_curve = [cash + quantity * first_close]
    trades: list[dict[str, Any]] = []
    total_turnover = 0.0

    for index in range(1, len(bars)):
        bar = bars[index]
        open_price = float(Decimal(str(bar["open"])))
        close_price = float(Decimal(str(bar["close"])))
        if open_price <= 0 or close_price <= 0:
            raise ValueError(f"bar {index} contains a non-positive execution price")
        equity_before = cash + quantity * open_price
        if equity_before <= 0:
            raise ValueError(f"equity is non-positive before execution at bar {index}")

        target_exposure = max(-1.0, min(1.0, float(positions[index - 1])))
        target_quantity = target_exposure * equity_before / open_price
        delta_quantity = target_quantity - quantity
        if abs(delta_quantity) > 1e-10:
            cash_before = cash
            quantity_before = quantity
            notional = abs(delta_quantity) * open_price
            cash -= delta_quantity * open_price
            quantity = target_quantity
            total_turnover += notional
            side = "BUY" if delta_quantity > 0 else "SELL"
            trades.append(
                {
                    "sequence": len(trades) + 1,
                    "index": index,
                    "open_time": str(bar["open_time"]),
                    "side": side,
                    "direction": "LONG" if quantity > 1e-10 else "SHORT" if quantity < -1e-10 else "FLAT",
                    "quantity": round(abs(delta_quantity), 8),
                    "price": round(open_price, 8),
                    "notional": round(notional, 8),
                    "target_exposure": round(target_exposure, 6),
                    "position_before": round(quantity_before, 8),
                    "position_after": round(quantity, 8),
                    "cash_before": round(cash_before, 8),
                    "cash_after": round(cash, 8),
                }
            )
        equity_curve.append(cash + quantity * close_price)

    returns = [
        equity_curve[index] / equity_curve[index - 1] - 1.0
        for index in range(1, len(equity_curve))
        if abs(equity_curve[index - 1]) > 1e-12
    ]
    mean = sum(returns) / max(len(returns), 1)
    variance = sum((value - mean) ** 2 for value in returns) / max(len(returns) - 1, 1)
    deviation = math.sqrt(variance)
    downside = math.sqrt(sum(min(value, 0.0) ** 2 for value in returns) / max(len(returns), 1))
    peak = equity_curve[0]
    max_drawdown = 0.0
    for equity in equity_curve:
        peak = max(peak, equity)
        max_drawdown = min(max_drawdown, equity / peak - 1.0)
    final_equity = equity_curve[-1]
    metrics = {
        "initial_equity": round(initial_equity, 8),
        "final_equity": round(final_equity, 8),
        "net_profit": round(final_equity - initial_equity, 8),
        "total_return": round(final_equity / initial_equity - 1.0, 8),
        "sharpe": round((mean / deviation * math.sqrt(252)) if deviation > 1e-12 else 0.0, 4),
        "sortino": round((mean / downside * math.sqrt(252)) if downside > 1e-12 else 0.0, 4),
        "max_drawdown": round(max_drawdown, 8),
        "turnover": round(total_turnover / initial_equity, 8),
        "trade_count": len(trades),
        "buy_count": sum(1 for trade in trades if trade["side"] == "BUY"),
        "sell_count": sum(1 for trade in trades if trade["side"] == "SELL"),
    }
    return {
        "metrics": metrics,
        "equity_curve": [round(value, 8) for value in equity_curve],
        "trades": trades,
        "final_cash": round(cash, 8),
        "final_position": round(quantity, 8),
    }


def _coefficient_summary(values: list[float], positions: list[float]) -> dict[str, float | str]:
    """Expose factor values and AlphaMaster-compatible target exposure."""
    latest_value = values[-1]
    latest_exposure = positions[-1]
    mean = sum(values) / max(len(values), 1)
    variance = sum((value - mean) ** 2 for value in values) / max(len(values), 1)
    direction = "LONG" if latest_exposure > 0.05 else "SHORT" if latest_exposure < -0.05 else "FLAT"
    return {
        "latest_factor_value": round(latest_value, 8),
        "target_exposure": round(latest_exposure, 6),
        "mean": round(mean, 8),
        "stddev": round(math.sqrt(variance), 8),
        "positive_ratio": round(sum(1 for value in values if value > 0) / max(len(values), 1), 6),
        "direction": direction,
    }


def deterministic_run_from_snapshot(
    *,
    run_id: str,
    provider_id: str,
    instrument_id: str,
    timeframe: CanonicalTimeframe,
    snapshot_id: str,
    snapshot_hash: str,
    created_at: str,
    bars: tuple[dict[str, Any], ...],
    engine_id: str = "deterministic_baseline_v1",
) -> dict[str, Any]:
    """Pure deterministic calculation over an already frozen snapshot.

    Callers supply verified frozen bars, identity and timestamps. This module
    neither reads caches/artifacts nor allocates lifecycle state.
    """
    if engine_id != "deterministic_baseline_v1":
        raise ResearchEngineUnavailableError("Only the legacy deterministic calculation is available here; use the F1 contract for formal research")
    if len(bars) < 40:
        raise ValueError("at least 40 closed canonical bars are required for a factor run")
    closes = [float(Decimal(item["close"])) for item in bars]
    fast, slow = _ema(closes, 6), _ema(closes, 20)
    momentum = [0.0 if i < 5 else closes[i] / closes[i - 5] - 1.0 for i in range(len(closes))]
    mean_reversion = [0.0 if slow[i] == 0 else -(closes[i] / slow[i] - 1.0) for i in range(len(closes))]
    formulas = [
        ("EMA_SPREAD(CLOSE, 6, 20)", [(fast[i] - slow[i]) / max(abs(slow[i]), 1e-9) for i in range(len(closes))], "trend_moving_average"),
        ("MOMENTUM(CLOSE, 5)", momentum, "momentum_price"),
        ("NEG_DEVIATION(CLOSE, EMA20)", mean_reversion, "mean_reversion_volatility"),
    ]
    candidates: list[dict[str, Any]] = []
    for formula, raw, family in formulas:
        positions = [math.tanh(value * 12.0) for value in raw]
        metrics, equity, trades = _metrics(positions, closes)
        factor_id = f"fac_{hashlib.sha256((snapshot_hash + formula).encode()).hexdigest()[:12]}"
        candidates.append({
            "factor_id": factor_id,
            "revision": 1,
            "formula": formula,
            "family": family,
            "engine_id": engine_id,
            "state": "DRAFT", "validation_origin": "LEGACY", "validation_state": "NOT_RUN", "can_publish": False,
            "metrics": metrics,
            "coefficient_summary": _coefficient_summary(raw, positions),
            "coefficient_series": [round(value, 8) for value in raw],
            "equity_curve": [round(value, 6) for value in equity],
            "trades": trades,
            "snapshot_id": snapshot_id,
            "snapshot_hash": snapshot_hash,
            "positions": positions,
        })
    candidates.sort(key=lambda item: item["metrics"]["sharpe"], reverse=True)
    return {
        "run_id": run_id,
        "state": "COMPLETED",
        "engine_id": engine_id,
        "provider_id": provider_id,
        "instrument_id": instrument_id,
        "timeframe": timeframe.value,
        "snapshot_id": snapshot_id,
        "snapshot_hash": snapshot_hash,
        "created_at": created_at,
        "candidates": candidates,
        "events": [
            {"sequence": 1, "type": "snapshot_resolved", "message": f"resolved {len(bars)} closed canonical bars from immutable snapshot"},
            {"sequence": 2, "type": "completed", "message": "completed deterministic constrained factor baseline search"},
        ],
    }

