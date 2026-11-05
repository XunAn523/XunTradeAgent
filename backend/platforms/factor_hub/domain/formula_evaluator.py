"""Frozen v1 template semantics, independently reusable after search."""
from __future__ import annotations

from dataclasses import dataclass
import math



EVALUATOR_VERSION = "template-evaluator-v1"


@dataclass(frozen=True)
class FormulaResult:
    values: tuple[float | None, ...]
    valid_mask: tuple[bool, ...]
    warmup: int
    reasons: dict[str, int]


def formula_node_count(kind: str) -> int:
    return {"MOMENTUM": 5, "EMA_SPREAD": 7, "MEAN_REVERSION": 6,
            "VOLATILITY": 8, "PRICE_VOLUME": 12}[kind]


def formula_warmup(kind: str, parameters: dict[str, int]) -> int:
    if kind == "EMA_SPREAD":
        return max(parameters.values())
    return parameters["window"] + (1 if kind in {"MOMENTUM", "VOLATILITY", "PRICE_VOLUME"} else 0)


def _number(value) -> float | None:
    try:
        number = float(value)
        return number if math.isfinite(number) and abs(number) <= 1e100 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _sma(values: list, period: int) -> list:
    out = [None] * len(values)
    for i in range(period - 1, len(values)):
        window = values[i-period+1:i+1]
        if all(value is not None for value in window):
            out[i] = sum(window) / period
    return out


def _ema(values: list, period: int) -> list:
    out = [None] * len(values)
    seed = values[:period]
    if len(seed) < period or any(value is None for value in seed):
        return out
    current = sum(seed) / period
    out[period-1] = current
    alpha = 2 / (period + 1)
    for i in range(period, len(values)):
        if values[i] is None:
            break  # A missing price does not silently create a new EMA seed.
        current += alpha * (values[i] - current)
        out[i] = current
    return out


def evaluate_formula(definition: dict, bars: tuple[dict, ...]) -> FormulaResult:
    from platforms.factor_hub.domain.registry import validate_formula_definition
    definition = validate_formula_definition(definition)
    kind, parameters = definition["kind"], definition["parameters"]
    if not 1 <= len(bars) <= 50000:
        raise ValueError("formula evaluation requires 1 to 50000 bars")
    close = [_number(bar.get("close")) for bar in bars]
    close = [value if value is not None and value > 0 else None for value in close]
    values = [None] * len(bars)
    warmup = formula_warmup(kind, parameters)
    reason_counts = {"WARMUP": min(warmup - 1, len(bars)), "MISSING_OR_UNDEFINED": 0}
    if kind == "EMA_SPREAD":
        fast = _ema(close, parameters["fast"])
        slow = _ema(close, parameters["slow"])
        for i in range(warmup - 1, len(bars)):
            if fast[i] is not None and slow[i] is not None and abs(slow[i]) > 1e-12:
                values[i] = (fast[i] - slow[i]) / slow[i]
    else:
        n = parameters["window"]
        mean = _sma(close, n) if kind == "MEAN_REVERSION" else None
        volume = [_number(bar.get("volume")) for bar in bars] if kind == "PRICE_VOLUME" else None
        volume = [value if value is not None and value >= 0 else None for value in volume] if volume else volume
        volume_mean = _sma(volume, n) if volume else None
        for i in range(warmup - 1, len(bars)):
            if close[i] is None:
                continue
            if kind in {"MOMENTUM", "PRICE_VOLUME"}:
                if close[i-n] is None or close[i-n] <= 1e-12:
                    continue
                value = close[i] / close[i-n] - 1
                if kind == "PRICE_VOLUME":
                    if volume[i] is None or volume_mean[i] is None or volume_mean[i] <= 1e-12:
                        continue
                    value *= volume[i] / volume_mean[i] - 1
                values[i] = value
            elif kind == "MEAN_REVERSION":
                if mean[i] is not None and abs(mean[i]) > 1e-12:
                    values[i] = -(close[i] / mean[i] - 1)
            elif kind == "VOLATILITY":
                window = close[i-n:i+1]
                if any(value is None or value <= 1e-12 for value in window):
                    continue
                returns = [window[j] / window[j-1] - 1 for j in range(1, len(window))]
                average = sum(returns) / len(returns)
                values[i] = math.sqrt(sum((value - average)**2 for value in returns) / len(returns))
    for i, value in enumerate(values):
        if value is not None and not math.isfinite(value):
            values[i] = None
        if i >= warmup - 1 and values[i] is None:
            reason_counts["MISSING_OR_UNDEFINED"] += 1
    return FormulaResult(tuple(values), tuple(value is not None for value in values), warmup, reason_counts)
