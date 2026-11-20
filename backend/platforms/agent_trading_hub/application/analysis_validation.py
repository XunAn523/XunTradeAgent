"""PA-inspired semantic validation for canonical Agent decisions."""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from typing import Any

from platforms.agent_trading_hub.domain.models import AnalysisSnapshot
from platforms.shared.kernel.errors import AgentTradeSignalInvalidError


_DIRECTIONS = frozenset({"BULLISH", "BEARISH", "NEUTRAL"})
_ACTIONS = frozenset({"NO_TRADE", "ENTER_LONG", "ENTER_SHORT"})
_ORDER_KINDS = frozenset({"NO_TRADE", "LIMIT", "MARKET", "BREAKOUT"})
_BAR_REFERENCE = re.compile(r"^K(?P<start>\d+)(?:-K(?P<end>\d+))?$")


def validate_diagnosis(snapshot: AnalysisSnapshot, payload: dict[str, Any]) -> dict[str, object]:
    """Reject malformed Stage 1 output before it can influence Stage 2."""
    errors: list[str] = []
    trend = payload.get("trend")
    if not isinstance(trend, dict) or trend.get("direction") not in _DIRECTIONS:
        errors.append("trend.direction must be BULLISH, BEARISH, or NEUTRAL")
    for field in ("market_structure", "quality", "source_profile"):
        if not str(payload.get(field, "")).strip():
            errors.append(f"{field} is required")
    confidence = _integer(payload.get("confidence"))
    if confidence is None or not 0 <= confidence <= 100:
        errors.append("confidence must be an integer from 0 through 100")
    levels = payload.get("key_levels")
    support = _decimal(levels.get("support") if isinstance(levels, dict) else None)
    resistance = _decimal(levels.get("resistance") if isinstance(levels, dict) else None)
    if support is None or resistance is None or support > resistance:
        errors.append("key_levels must contain finite support <= resistance")
    volatility = payload.get("volatility")
    if not isinstance(volatility, dict) or not str(volatility.get("label", "")).strip():
        errors.append("volatility.label is required")
    if payload.get("source_profile") != snapshot.profile.profile:
        errors.append("source_profile must match the validated snapshot")
    evidence = payload.get("evidence")
    if not isinstance(evidence, list) or not evidence:
        errors.append("evidence must contain at least one closed-bar observation")
    elif not all(_has_valid_reasoning_node(node, len(snapshot.closed_bars)) for node in evidence):
        errors.append("every evidence item requires meaningful node_id, question, answer, reason and a valid closed-bar range")
    if errors:
        raise AgentTradeSignalInvalidError(
            "Stage 1 diagnosis failed semantic validation", details={"stage": "stage1", "errors": errors}
        )
    return {"stage": "stage1", "validation": {"status": "passed", "checks": 8}}


def validate_decision(
    snapshot: AnalysisSnapshot,
    diagnosis: dict[str, Any],
    payload: dict[str, Any],
    *,account_context:dict|None=None,
) -> dict[str, object]:
    """Enforce PA-style price, stop, target, risk/reward and trace invariants."""
    errors: list[str] = []
    action = payload.get("trade_action")
    managed={'REDUCE_LONG','EXIT_LONG','CANCEL_ORDER'} if account_context is not None else set()
    if action not in _ACTIONS|managed:
        errors.append("trade_action is invalid")
    if payload.get("order_kind") not in _ORDER_KINDS:
        errors.append("order_kind is invalid")
    confidence = _integer(payload.get("confidence"))
    if confidence is None or not 0 <= confidence <= 100:
        errors.append("confidence must be an integer from 0 through 100")
    trace = payload.get("decision_trace")
    if not isinstance(trace, list) or not trace:
        errors.append("decision_trace is required")
    elif not all(_has_valid_reasoning_node(node, len(snapshot.closed_bars)) for node in trace):
        errors.append(
            "every decision_trace node requires node_id, question, answer, reason, and a valid bar_range"
        )

    entry = _decimal(payload.get("entry_price"))
    stop_present = "stop_loss_price" in payload
    stop = _decimal(payload.get("stop_loss_price"))
    take_profits = payload.get("take_profits")
    if not isinstance(take_profits, list):
        errors.append("take_profits must be an array; an empty array is allowed")
        take_profits = []
    targets = [_decimal(value) for value in take_profits]
    if any(value is None for value in targets):
        errors.append("take_profits must contain finite prices")
    protection_mode = payload.get("protection_mode")

    # Explicit null is supported. A non-null invalid price must never be
    # silently reinterpreted as the absence of protection or an entry.
    for field, value in (("entry_price", entry), ("stop_loss_price", stop)):
        if payload.get(field) is not None and (value is None or value <= 0):
            errors.append(f"{field} must be a finite positive price or explicit null")
    if any(value is not None and value <= 0 for value in targets):
        errors.append("take_profits must contain positive prices")

    if not stop_present:
        errors.append("stop_loss_price must always be present; null is allowed")

    if action == "NO_TRADE":
        if entry is not None or stop is not None or take_profits:
            errors.append("NO_TRADE requires null entry/stop and no take-profit prices")
        if protection_mode != "NO_STOP":
            errors.append("NO_TRADE requires protection_mode=NO_STOP")
    elif action in managed:
        quantity=_decimal(account_context.get('quantity'))
        if action=='CANCEL_ORDER':
            pending={item['order_id'] for item in account_context.get('pending_orders',[])}
            if payload.get('cancel_order_id') not in pending or entry is not None:errors.append('cancel requires an owned pending order and null entry')
        elif quantity is None or quantity<=0 or payload.get('side')!='SELL' or entry is None:
            errors.append('long exit requires an owned long position, SELL and entry reference')
        if stop is not None or take_profits or protection_mode!='NO_STOP':errors.append('position management cannot open short protection')
    elif entry is None:
        errors.append("a trading action requires entry_price")
    else:
        if stop is None:
            if protection_mode != "NO_STOP":
                errors.append("a null stop_loss_price requires protection_mode=NO_STOP")
        elif protection_mode != "PRICE":
            errors.append("a numeric stop_loss_price requires protection_mode=PRICE")
        if action == "ENTER_LONG":
            if payload.get("side") != "BUY":
                errors.append("ENTER_LONG requires side=BUY")
            if stop is not None and stop >= entry:
                errors.append("long stop_loss_price must be below entry_price")
            if any(target is not None and target <= entry for target in targets):
                errors.append("long take-profit prices must be above entry_price")
        if action == "ENTER_SHORT":
            if payload.get("side") != "SELL":
                errors.append("ENTER_SHORT requires side=SELL")
            if stop is not None and stop <= entry:
                errors.append("short stop_loss_price must be above entry_price")
            if any(target is not None and target >= entry for target in targets):
                errors.append("short take-profit prices must be below entry_price")
        if stop is not None and targets and targets[0] is not None:
            risk = abs(entry - stop)
            reward = abs(targets[0] - entry)
            if risk == 0 or reward / risk < Decimal("1.0"):
                errors.append("first take-profit must provide risk/reward >= 1.0")

    if diagnosis.get("source_profile") != snapshot.profile.profile:
        errors.append("Stage 2 must be based on the current validated snapshot profile")
    if errors:
        raise AgentTradeSignalInvalidError(
            "Stage 2 decision failed semantic validation", details={"stage": "stage2", "errors": errors}
        )
    return {
        "stage": "stage2",
        "validation": {
            "status": "passed",
            "checks": 10,
            "stop_loss_nullable": True,
            "take_profit_optional": True,
        },
    }


def _has_valid_reasoning_node(node: object, available_bars: int) -> bool:
    return isinstance(node, dict) and all(
        isinstance(node.get(key), str) and node[key].strip()
        for key in ("node_id", "question", "answer", "reason")
    ) and _has_valid_bar_reference(node, available_bars)


def _has_valid_bar_reference(node: object, available_bars: int) -> bool:
    if not isinstance(node, dict):
        return False
    value = node.get("bar_range")
    if not isinstance(value, str):
        return False
    match = _BAR_REFERENCE.fullmatch(value.strip())
    if match is None:
        return False
    start = int(match.group("start"))
    end = int(match.group("end") or match.group("start"))
    return 1 <= start <= available_bars and 1 <= end <= available_bars


def _decimal(value: object) -> Decimal | None:
    if value is None:
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return parsed if parsed.is_finite() else None


def _integer(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if str(parsed) == str(value).strip() else None
