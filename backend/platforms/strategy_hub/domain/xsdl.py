"""Safe, deterministic JSON-only MVP compiler for user-authored XSDL v1."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any


_TIMEFRAMES = frozenset({"1m", "5m", "15m", "30m", "1h", "4h", "1d", "1month"})
_SCOPES = frozenset({"RESEARCH", "PAPER", "LIVE"})
_ORDER_TYPES = frozenset({"MARKET", "LIMIT"})
_TIME_IN_FORCE = frozenset({"DAY", "GTC"})
_ASSET_CLASSES = frozenset({
    "EQUITY", "FUND", "INDEX", "BOND", "FUTURE", "OPTION", "CRYPTO",
    "FX_SPOT", "FX_FORWARD", "CFD", "COMMODITY",
})


@dataclass(frozen=True, slots=True)
class XsdlValidation:
    valid: bool
    canonical_definition: dict[str, Any] | None
    errors: tuple[dict[str, str], ...]
    validation_hash: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "canonical_definition": self.canonical_definition,
            "errors": list(self.errors),
            "validation_hash": self.validation_hash,
            "compiler_id": "xsdl_compiler",
            "compiler_version": "xsdl.v1",
        }


def _error(path: str, message: str) -> dict[str, str]:
    return {"path": path, "message": message}


def _is_positive_number(value: Any, *, allow_zero: bool = False) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return number >= 0 if allow_zero else number > 0


def validate_xsdl(source_text: str) -> XsdlValidation:
    """Parse a user program without evaluating any expression or importing code."""
    text = source_text.strip()
    if not text:
        return XsdlValidation(False, None, (_error("$", "strategy source is empty"),), None)
    try:
        definition = json.loads(text)
    except json.JSONDecodeError as exc:
        return XsdlValidation(
            False,
            None,
            (_error(f"line {exc.lineno}, column {exc.colno}", f"invalid JSON: {exc.msg}"),),
            None,
        )
    if not isinstance(definition, dict):
        return XsdlValidation(False, None, (_error("$", "root must be a JSON object"),), None)

    errors: list[dict[str, str]] = []
    if definition.get("schema_version") != "xsdl.v1":
        errors.append(_error("schema_version", "must be 'xsdl.v1'"))
    if not isinstance(definition.get("name"), str) or not definition["name"].strip():
        errors.append(_error("name", "must be a non-empty string"))

    scope = definition.get("scope")
    if not isinstance(scope, dict):
        errors.append(_error("scope", "must be an object"))
    else:
        instruments = scope.get("instrument_ids")
        if not isinstance(instruments, list) or not instruments or not all(isinstance(item, str) and item for item in instruments):
            errors.append(_error("scope.instrument_ids", "must contain at least one canonical instrument_id"))
        if scope.get("timeframe") not in _TIMEFRAMES:
            errors.append(_error("scope.timeframe", f"must be one of {sorted(_TIMEFRAMES)}"))
        if scope.get("asset_class") not in _ASSET_CLASSES:
            errors.append(_error("scope.asset_class", f"must be one of {sorted(_ASSET_CLASSES)}"))
        if scope.get("trigger") != "ON_CLOSED_BAR":
            errors.append(_error("scope.trigger", "must be 'ON_CLOSED_BAR'"))
        if not isinstance(scope.get("data_profile_id"), str) or not scope["data_profile_id"].strip():
            errors.append(_error("scope.data_profile_id", "must explicitly reference an approved data profile"))

    inputs = definition.get("inputs", {})
    if not isinstance(inputs, dict):
        errors.append(_error("inputs", "must be an object"))
    rules = definition.get("rules")
    if not isinstance(rules, dict):
        errors.append(_error("rules", "must be an object"))
    else:
        for field in ("entry_long", "exit_long", "entry_short", "exit_short"):
            value = rules.get(field)
            if not isinstance(value, (str, bool)):
                errors.append(_error(f"rules.{field}", "must be a boolean or restricted expression string"))

    portfolio = definition.get("portfolio")
    if not isinstance(portfolio, dict):
        errors.append(_error("portfolio", "must be an object"))
    else:
        exposure = portfolio.get("target_exposure")
        if not _is_positive_number(exposure):
            errors.append(_error("portfolio.target_exposure", "must be a positive number"))
        elif float(exposure) > 1:
            errors.append(_error("portfolio.target_exposure", "must not exceed 1"))
        if portfolio.get("allow_short") not in (True, False):
            errors.append(_error("portfolio.allow_short", "must be a boolean"))

    order = definition.get("order_template")
    if not isinstance(order, dict):
        errors.append(_error("order_template", "must be an object"))
    else:
        if order.get("order_type") not in _ORDER_TYPES:
            errors.append(_error("order_template.order_type", "must be MARKET or LIMIT"))
        if order.get("time_in_force") not in _TIME_IN_FORCE:
            errors.append(_error("order_template.time_in_force", "must be DAY or GTC"))
        if "stop_loss_price" not in order:
            errors.append(_error("order_template.stop_loss_price", "field is required and may be null"))
        for field in ("stop_loss_price", "take_profit_price"):
            value = order.get(field)
            if value is not None and not isinstance(value, (str, int, float)):
                errors.append(_error(f"order_template.{field}", "must be null, a number, or a restricted expression"))
            if isinstance(value, (int, float)) and not _is_positive_number(value):
                errors.append(_error(f"order_template.{field}", "must be positive when supplied"))

    routing = definition.get("routing")
    if not isinstance(routing, dict):
        errors.append(_error("routing", "must be an object"))
    else:
        execution_scope = routing.get("execution_scope")
        if execution_scope not in _SCOPES:
            errors.append(_error("routing.execution_scope", "must be RESEARCH, PAPER, or LIVE"))
        if execution_scope == "RESEARCH" and routing.get("connection_id") is not None:
            errors.append(_error("routing.connection_id", "must be null for RESEARCH"))
        if execution_scope in {"PAPER", "LIVE"}:
            for field in ("connection_id", "account_binding_id"):
                if not isinstance(routing.get(field), str) or not routing[field].strip():
                    errors.append(_error(f"routing.{field}", "must be explicitly selected for PAPER or LIVE"))

    if errors:
        return XsdlValidation(False, None, tuple(errors), None)
    canonical = json.loads(json.dumps(definition, ensure_ascii=False, sort_keys=True, separators=(",", ":")))
    digest = hashlib.sha256(json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    return XsdlValidation(True, canonical, (), digest)


__all__ = ["XsdlValidation", "validate_xsdl"]
