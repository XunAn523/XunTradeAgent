"""Explicit sampling and metrics with unavailable states instead of fake zero."""
import math


METRICS_VERSION = "calendar-sampled-metrics-v1"


def periods_per_year(timeframe: str, *, annual_sessions: int, session_minutes: int) -> int:
    if annual_sessions < 1 or session_minutes < 1:
        raise ValueError("sampling requires positive session counts and minutes")
    if timeframe == "1month":
        return 12
    if timeframe == "1d":
        return annual_sessions
    intervals = {"1m": 1, "5m": 5, "15m": 15, "30m": 30, "1h": 60, "4h": 240}
    if timeframe not in intervals or session_minutes % intervals[timeframe]:
        raise ValueError("sampling timeframe does not divide the configured session")
    return annual_sessions * session_minutes // intervals[timeframe]


def performance_metrics(equity: list[float], *, annual_periods: int, turnover: float = 0) -> dict:
    if type(annual_periods) is not int or not 1 <= annual_periods <= 10_000_000:
        raise ValueError("annual_periods must be positive")
    if len(equity) < 2 or equity[0] <= 0 or any(not math.isfinite(value) or value < 0 for value in equity):
        raise ValueError("metrics require positive initial equity and finite non-negative observations")
    peak, drawdown = equity[0], 0.0
    for value in equity:
        peak = max(peak, value)
        drawdown = min(drawdown, value / peak - 1)
    result = {"metrics_version": METRICS_VERSION, "total_return": equity[-1] / equity[0] - 1,
              "max_drawdown": drawdown, "turnover": turnover, "annual_periods": annual_periods,
              "sample_count": len(equity)-1, "sharpe": None, "sortino": None, "annual_return": None}
    if not math.isfinite(result["total_return"]):
        return {**result, "total_return": None, "risk_status": "NUMERIC_UNAVAILABLE"}
    if any(value <= 0 for value in equity):
        return {**result, "risk_status": "NON_POSITIVE_EQUITY"}
    returns = [equity[i] / equity[i-1] - 1 for i in range(1, len(equity))]
    if any(not math.isfinite(value) for value in returns):
        return {**result, "risk_status": "NUMERIC_UNAVAILABLE"}
    try:
        result["annual_return"] = math.expm1(math.log(equity[-1] / equity[0]) * annual_periods / len(returns))
    except OverflowError:
        result["annual_return_status"] = "NUMERIC_UNAVAILABLE"
    if len(returns) < 2:
        return {**result, "risk_status": "INSUFFICIENT_SAMPLES"}
    mean = sum(returns) / len(returns)
    if not math.isfinite(mean):
        return {**result, "risk_status": "NUMERIC_UNAVAILABLE"}
    try:
        deviation = math.sqrt(sum((value - mean)**2 for value in returns) / (len(returns)-1))
        downside = math.sqrt(sum(min(value, 0)**2 for value in returns) / len(returns))
    except OverflowError:
        return {**result, "risk_status": "NUMERIC_UNAVAILABLE"}
    if not math.isfinite(deviation) or not math.isfinite(downside):
        return {**result, "risk_status": "NUMERIC_UNAVAILABLE"}
    result["risk_status"] = "COMPUTABLE" if deviation > 1e-12 else "ZERO_VARIANCE"
    if deviation > 1e-12:
        result["sharpe"] = mean / deviation * math.sqrt(annual_periods)
    if downside > 1e-12:
        result["sortino"] = mean / downside * math.sqrt(annual_periods)
    else:
        result["sortino_status"] = "ZERO_DOWNSIDE"
    return result
