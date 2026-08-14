"""Small, deterministic runtime shared by the Strategy MVP paths.

The module has no broker dependency.  It turns a factor's target exposure into
an auditable strategy policy and then emits a broker-neutral *research* signal.
The signal deliberately contains the Trading Hub protection keys even when
they are empty: ``stop_loss_price`` is always present and may be ``None``;
``take_profit_price`` is optional.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any


def default_entry_rules() -> dict[str, Any]:
    return {"signal": "factor_target_exposure", "entry_threshold": 0.05}


def default_exit_rules() -> dict[str, Any]:
    return {"signal": "factor_target_exposure_cross_zero", "flat_threshold": 0.05}


def default_risk_rules() -> dict[str, Any]:
    return {
        "max_target_exposure": 1.0,
        "stop_loss_price": None,
        "take_profit_price": None,
        "time_in_force": "DAY",
    }


def normalize_risk_rules(value: dict[str, Any] | None) -> dict[str, Any]:
    result = {**default_risk_rules(), **(value or {})}
    exposure = float(result["max_target_exposure"])
    if not 0 < exposure <= 1:
        raise ValueError("max_target_exposure must be in (0, 1]")
    result["max_target_exposure"] = round(exposure, 6)
    for field in ("stop_loss_price", "take_profit_price"):
        raw = result.get(field)
        if raw in (None, ""):
            result[field] = None
            continue
        price = float(raw)
        if price <= 0:
            raise ValueError(f"{field} must be positive when provided")
        result[field] = f"{price:.8f}".rstrip("0").rstrip(".")
    if result.get("time_in_force") not in {"DAY", "GTC"}:
        raise ValueError("time_in_force must be DAY or GTC")
    return result


def positions_for_strategy(
    factor_positions: list[float],
    entry_rules: dict[str, Any] | None,
    exit_rules: dict[str, Any] | None,
    risk_rules: dict[str, Any] | None,
) -> list[float]:
    """Apply the strategy revision's thresholds and exposure cap.

    This is intentionally distinct from factor replay.  A strategy can remain
    flat inside its dead-band and is capped by its own risk revision.
    """
    entry = entry_rules or default_entry_rules()
    exit = exit_rules or default_exit_rules()
    risk = normalize_risk_rules(risk_rules)
    entry_threshold = abs(float(entry.get("entry_threshold", 0.05)))
    flat_threshold = abs(float(exit.get("flat_threshold", entry_threshold)))
    cap = float(risk["max_target_exposure"])
    output: list[float] = []
    was_active = False
    for value in factor_positions:
        raw = max(-1.0, min(1.0, float(value)))
        threshold = flat_threshold if was_active else entry_threshold
        exposure = 0.0 if abs(raw) < threshold else max(-cap, min(cap, raw))
        output.append(exposure)
        was_active = abs(exposure) >= 1e-12
    return output


def action_for_exposure(exposure: float) -> tuple[str, str | None, str]:
    if exposure > 0.05:
        return "ENTER_LONG", "BUY", "OPEN"
    if exposure < -0.05:
        return "ENTER_SHORT", "SELL", "OPEN"
    return "EXIT_TO_FLAT", None, "CLOSE"


def strategy_signal(
    *,
    strategy_id: str,
    strategy_revision: int,
    factor_id: str,
    provider_id: str,
    instrument_id: str,
    asset_class: str,
    timeframe: str,
    snapshot_id: str,
    snapshot_hash: str,
    open_time: str,
    bar_revision: int,
    target_exposure: float,
    risk_rules: dict[str, Any] | None,
) -> dict[str, Any]:
    risk = normalize_risk_rules(risk_rules)
    action, side, position_effect = action_for_exposure(target_exposure)
    generated_at = datetime.now(timezone.utc)
    return {
        "schema_version": "strategy.trade_signal.v1",
        "signal_id": None,
        "strategy_id": strategy_id,
        "strategy_revision": strategy_revision,
        "factor_id": factor_id,
        "provider_id": provider_id,
        "instrument_id": instrument_id,
        "asset_class": asset_class,
        "timeframe": timeframe,
        "snapshot_id": snapshot_id,
        "snapshot_hash": snapshot_hash,
        "bar_open_time": open_time,
        "bar_revision": bar_revision,
        "action": action,
        "side": side,
        "position_effect": position_effect,
        "order_type": "MARKET",
        "target_exposure": round(float(target_exposure), 6),
        # Required key: a strategy may intentionally have no price stop.
        "stop_loss_price": risk["stop_loss_price"],
        "take_profit_price": risk["take_profit_price"],
        "time_in_force": risk["time_in_force"],
        "confidence": round(min(1.0, max(0.0, abs(float(target_exposure)))), 4),
        "expires_at": (generated_at + timedelta(hours=24)).isoformat(),
        "execution_scope": "RESEARCH",
        "status": "RESEARCH_ONLY",
        "generated_at": generated_at.isoformat(),
    }
