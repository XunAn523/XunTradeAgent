"""Static compiler for the safe Python strategy authoring DSL.

The source is real Python syntax, but it is *never imported or executed* while
being saved, validated, published, or route-checked.  We parse its AST and
accept one declarative ``strategy = Strategy(...)`` assignment.  Rule lambdas
are compiled to bounded typed expressions and retained as auditable source text.
"""

from __future__ import annotations

import ast
import hashlib
import json
import math
from dataclasses import dataclass
from typing import Any
from platforms.strategy_hub.domain.expressions import compile_expression, IR_VERSION
from platforms.strategy_hub.domain.factor_references import factor_references,used_factor_aliases

COMPILER_VERSION = "python_strategy.v3"


_TIMEFRAMES = frozenset({"1m", "5m", "15m", "30m", "1h", "4h", "1d", "1month"})
_SCOPES = frozenset({"RESEARCH", "PAPER", "LIVE"})
_ORDER_TYPES = frozenset({"MARKET", "LIMIT"})
_TIME_IN_FORCE = frozenset({"DAY", "GTC"})
_ASSET_CLASSES = frozenset({
    "EQUITY", "FUND", "INDEX", "BOND", "FUTURE", "OPTION", "CRYPTO",
    "FX_SPOT", "FX_FORWARD", "CFD", "COMMODITY",
})
_CONSTRUCTORS = frozenset({"Strategy", "Scope", "Rules", "Portfolio", "OrderTemplate", "Routing"})
_RULE_CONTEXT_METHODS = frozenset({"ema", "sma", "atr", "rsi", "close", "open", "high", "low", "volume", "crosses_above", "crosses_below", "position", "factor"})


@dataclass(frozen=True, slots=True)
class PythonStrategyValidation:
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
            "compiler_id": "python_strategy_compiler",
            "compiler_version": COMPILER_VERSION,
        }


def _error(path: str, message: str) -> dict[str, str]:
    return {"path": path, "message": message}


def _is_positive_number(value: Any, *, allow_zero: bool = False) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(number) and (number >= 0 if allow_zero else number > 0)


def _call_name(node: ast.expr) -> str | None:
    return node.id if isinstance(node, ast.Name) else None


def _literal(node: ast.AST, path: str, errors: list[dict[str, str]], *, allow_rule_lambda: bool = False) -> Any:
    if isinstance(node, ast.Constant) and isinstance(node.value, (str, int, float, bool, type(None))):
        return node.value
    if isinstance(node, (ast.List, ast.Tuple)):
        return [_literal(item, f"{path}[{index}]", errors, allow_rule_lambda=allow_rule_lambda) for index, item in enumerate(node.elts)]
    if isinstance(node, ast.Dict):
        value: dict[str, Any] = {}
        for key, item in zip(node.keys, node.values, strict=True):
            if not isinstance(key, ast.Constant) or not isinstance(key.value, str):
                errors.append(_error(path, "dictionary keys must be string literals"))
                continue
            value[key.value] = _literal(item, f"{path}.{key.value}", errors, allow_rule_lambda=allow_rule_lambda)
        return value
    if isinstance(node, ast.Call) and _call_name(node.func) in _CONSTRUCTORS:
        if node.args:
            errors.append(_error(path, "constructor calls accept keyword arguments only"))
        value: dict[str, Any] = {}
        for keyword in node.keywords:
            if keyword.arg is None:
                errors.append(_error(path, "**kwargs are not allowed"))
                continue
            value[keyword.arg] = _literal(
                keyword.value,
                f"{path}.{keyword.arg}",
                errors,
                allow_rule_lambda=_call_name(node.func) == "Rules",
            )
        return value
    if allow_rule_lambda and isinstance(node, ast.Lambda):
        if len(node.args.args) != 1 or node.args.args[0].arg != "ctx" or node.args.defaults or node.args.kwonlyargs:
            errors.append(_error(path, "rule lambda must have exactly one parameter named ctx"))
            return None
        _validate_rule_expression(node.body, path, errors)
        return ast.unparse(node)
    errors.append(_error(path, "only literal values, approved constructors, and Rules lambdas are allowed"))
    return None


def _validate_rule_expression(node: ast.AST, path: str, errors: list[dict[str, str]]) -> None:
    """Surface check before the typed expression compiler enforces budgets."""
    allowed_nodes = (
        ast.BoolOp, ast.BinOp, ast.UnaryOp, ast.Compare, ast.Call, ast.Attribute,
        ast.Name, ast.Constant, ast.Load, ast.And, ast.Or, ast.Not, ast.USub,
        ast.UAdd, ast.Add, ast.Sub, ast.Mult, ast.Div, ast.Mod, ast.Pow,
        ast.Eq, ast.NotEq, ast.Gt, ast.GtE, ast.Lt, ast.LtE, ast.In, ast.NotIn,
    )
    for child in ast.walk(node):
        if not isinstance(child, allowed_nodes):
            errors.append(_error(path, f"{type(child).__name__} is not allowed in a strategy rule"))
            continue
        if isinstance(child, ast.Name) and child.id != "ctx":
            errors.append(_error(path, "only the ctx rule parameter may be referenced"))
        if isinstance(child, ast.Attribute):
            if child.attr.startswith("_"):
                errors.append(_error(path, "private attributes are not allowed in a strategy rule"))
            if not isinstance(child.value, ast.Name) or child.value.id != "ctx":
                errors.append(_error(path, "rule attributes must belong directly to ctx"))
            elif child.attr not in _RULE_CONTEXT_METHODS:
                errors.append(_error(path, f"ctx.{child.attr} is not an approved market function"))
        if isinstance(child, ast.Call):
            if not isinstance(child.func, ast.Attribute) or child.func.attr not in _RULE_CONTEXT_METHODS:
                errors.append(_error(path, "only approved ctx market functions may be called"))
            if child.keywords:
                errors.append(_error(path, "rule function keyword arguments are not allowed"))


def _parse_source(source_text: str) -> tuple[dict[str, Any] | None, list[dict[str, str]]]:
    text = source_text.strip()
    if not text:
        return None, [_error("$", "strategy source is empty")]
    try:
        if len(text) > 100_000:
            return None, [_error("$", "strategy source exceeds budget")]
        tree = ast.parse(text, mode="exec")
        if len(list(ast.walk(tree))) > 2048:
            return None, [_error("$", "strategy AST exceeds node budget")]
    except (SyntaxError, RecursionError) as exc:
        line = getattr(exc, "lineno", 1) or 1
        column = (getattr(exc, "offset", 1) or 1) - 1
        return None, [_error(f"line {line}, column {column}", str(exc))]

    errors: list[dict[str, str]] = []
    strategy_call: ast.Call | None = None
    for index, statement in enumerate(tree.body):
        if isinstance(statement, ast.Expr) and index == 0 and isinstance(statement.value, ast.Constant) and isinstance(statement.value.value, str):
            continue
        if isinstance(statement, ast.ImportFrom):
            if statement.module != "xuntradeagent.strategy" or statement.level != 0:
                errors.append(_error(f"line {statement.lineno}", "only imports from xuntradeagent.strategy are allowed"))
                continue
            for alias in statement.names:
                if alias.name not in _CONSTRUCTORS or alias.asname is not None:
                    errors.append(_error(f"line {statement.lineno}", "only approved strategy DSL constructors may be imported without aliases"))
            continue
        if isinstance(statement, ast.Assign) and len(statement.targets) == 1 and isinstance(statement.targets[0], ast.Name) and statement.targets[0].id == "strategy" and isinstance(statement.value, ast.Call) and _call_name(statement.value.func) == "Strategy":
            if strategy_call is not None:
                errors.append(_error(f"line {statement.lineno}", "strategy may be assigned only once"))
            strategy_call = statement.value
            continue
        errors.append(_error(f"line {getattr(statement, 'lineno', 1)}", "only imports and one strategy = Strategy(...) assignment are allowed"))

    if strategy_call is None:
        errors.append(_error("strategy", "define strategy = Strategy(...)"))
        return None, errors
    if strategy_call.args:
        errors.append(_error("strategy", "Strategy accepts keyword arguments only"))
    definition: dict[str, Any] = {}
    for keyword in strategy_call.keywords:
        if keyword.arg is None:
            errors.append(_error("strategy", "**kwargs are not allowed"))
            continue
        definition[keyword.arg] = _literal(keyword.value, keyword.arg, errors)
    return definition, errors


def _validate_definition(definition: dict[str, Any], errors: list[dict[str, str]]) -> None:
    allowed = {
        "$": {"schema_version", "name", "scope", "inputs", "rules", "portfolio", "order_template", "routing"},
        "scope": {"instrument_ids", "asset_class", "timeframe", "trigger", "data_profile_id"},
        "rules": {"entry_long", "exit_long", "entry_short", "exit_short"},
        "portfolio": {"target_exposure", "allow_short"},
        "order_template": {"order_type", "time_in_force", "stop_loss_price", "take_profit_price", "limit_price"},
        "routing": {"execution_scope", "connection_id", "account_binding_id"},
    }
    for section, keys in allowed.items():
        value = definition if section == "$" else definition.get(section)
        if isinstance(value, dict):
            for key in value.keys() - keys:
                errors.append(_error(f"{section}.{key}", "unsupported strategy field"))
    if definition.get("schema_version") != "python_strategy.v1":
        errors.append(_error("schema_version", "must be 'python_strategy.v1'"))
    if not isinstance(definition.get("name"), str) or not definition["name"].strip():
        errors.append(_error("name", "must be a non-empty string"))

    scope = definition.get("scope")
    if not isinstance(scope, dict):
        errors.append(_error("scope", "must be Scope(...) or a literal dictionary"))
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

    if not isinstance(definition.get("inputs", {}), dict):
        errors.append(_error("inputs", "must be a literal dictionary"))
        references={}
    else:
        try:
            references=factor_references(definition)
        except (ValueError,TypeError,AttributeError) as exc:
            errors.append(_error("inputs.factors",str(exc)))
            references={}
    def check_aliases(expression,expected):
        compiled=compile_expression(expression,expected=expected)
        if used_factor_aliases(compiled)-set(references):
            raise ValueError("ctx.factor must reference an alias declared in inputs.factors")
    rules = definition.get("rules")
    if not isinstance(rules, dict):
        errors.append(_error("rules", "must be Rules(...) or a literal dictionary"))
    else:
        for field in ("entry_long", "exit_long", "entry_short", "exit_short"):
            value = rules.get(field)
            if not isinstance(value, (str, bool)):
                errors.append(_error(f"rules.{field}", "must be false, true, a restricted expression, or a lambda ctx: ..."))
            else:
                try:
                    check_aliases(value,"bool")
                except ValueError as exc:
                    errors.append(_error(f"rules.{field}", str(exc)))

    portfolio = definition.get("portfolio")
    if not isinstance(portfolio, dict):
        errors.append(_error("portfolio", "must be Portfolio(...) or a literal dictionary"))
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
        errors.append(_error("order_template", "must be OrderTemplate(...) or a literal dictionary"))
    else:
        if order.get("order_type") not in _ORDER_TYPES:
            errors.append(_error("order_template.order_type", "must be MARKET or LIMIT"))
        if order.get("time_in_force") not in _TIME_IN_FORCE:
            errors.append(_error("order_template.time_in_force", "must be DAY or GTC"))
        if "stop_loss_price" not in order:
            errors.append(_error("order_template.stop_loss_price", "field is required and may be None"))
        if order.get("order_type") == "LIMIT" and order.get("limit_price") is None:
            errors.append(_error("order_template.limit_price", "LIMIT requires a number or restricted expression"))
        for field in ("stop_loss_price", "take_profit_price", "limit_price"):
            value = order.get(field)
            if value is not None and not isinstance(value, (str, int, float)):
                errors.append(_error(f"order_template.{field}", "must be None, a number, or a restricted expression string"))
            if isinstance(value, (int, float)) and not _is_positive_number(value):
                errors.append(_error(f"order_template.{field}", "must be positive when supplied"))
            if value is not None:
                try:
                    check_aliases(value,"number")
                except ValueError as exc:
                    errors.append(_error(f"order_template.{field}", str(exc)))

    routing = definition.get("routing")
    if not isinstance(routing, dict):
        errors.append(_error("routing", "must be Routing(...) or a literal dictionary"))
    else:
        execution_scope = routing.get("execution_scope")
        if execution_scope not in _SCOPES:
            errors.append(_error("routing.execution_scope", "must be RESEARCH, PAPER, or LIVE"))
        if execution_scope == "RESEARCH" and routing.get("connection_id") is not None:
            errors.append(_error("routing.connection_id", "must be None for RESEARCH"))
        if execution_scope in {"PAPER", "LIVE"}:
            for field in ("connection_id", "account_binding_id"):
                if not isinstance(routing.get(field), str) or not routing[field].strip():
                    errors.append(_error(f"routing.{field}", "must be explicitly selected for PAPER or LIVE"))


def validate_python_strategy(source_text: str) -> PythonStrategyValidation:
    """Compile declarative Python source into a canonical immutable strategy definition."""
    definition, errors = _parse_source(source_text)
    if definition is None:
        return PythonStrategyValidation(False, None, tuple(errors), None)
    _validate_definition(definition, errors)
    if errors:
        return PythonStrategyValidation(False, None, tuple(errors), None)
    canonical = json.loads(json.dumps(definition, ensure_ascii=False, sort_keys=True, separators=(",", ":")))
    canonical["runtime_contract"] = {"expression_version": IR_VERSION,
        "rules": {name: compile_expression(value, expected="bool") for name, value in canonical["rules"].items()}}
    digest = hashlib.sha256(json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    return PythonStrategyValidation(True, canonical, (), digest)


__all__ = ["PythonStrategyValidation", "validate_python_strategy"]
