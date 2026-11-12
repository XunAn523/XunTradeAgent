"""Causal indicator context and deterministic research signal semantics."""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import math
import operator
from typing import Any

from platforms.strategy_hub.domain.expressions import IR_VERSION, compile_expression


EVALUATOR_VERSION = "user-strategy-evaluator-v2"
SEMANTICS_VERSION = "exit-first-target-exposure-v1"


class EvaluationUnavailable(ValueError):
    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


def finite(value: Any) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise EvaluationUnavailable("NUMERIC_UNAVAILABLE", "market input is missing or non-numeric") from exc
    if not math.isfinite(number) or abs(number) > 1e100:
        raise EvaluationUnavailable("NUMERIC_UNAVAILABLE", "non-finite or out-of-bounds result")
    return number


@dataclass
class ReadOnlyContext:
    bars: tuple[dict, ...]
    quantity: float
    budget: int = 500_000
    operations: int = 0
    _cache: dict = field(default_factory=dict)
    factor_values: dict = field(default_factory=dict)
    vector_store: Any = None

    def spend(self, count=1):
        self.operations += count
        if self.operations > self.budget:
            raise EvaluationUnavailable("BUDGET_EXCEEDED", "strategy operation budget exceeded")

    def value(self, name: str, args: list, index: int) -> float:
        self.spend()
        if index < 0:
            raise EvaluationUnavailable("WARMUP_REQUIRED", "previous closed bar is unavailable")
        if name == "position":
            return finite(self.quantity)
        if name=="factor":
            alias=args[0]
            offset=args[1] if len(args)>1 else 0
            values=self.factor_values.get(alias)
            if values is None or index<offset or index-offset>=len(values) or values[index-offset] is None:
                raise EvaluationUnavailable("FACTOR_VALUE_UNAVAILABLE","published factor value or required history is unavailable")
            return finite(values[index-offset])
        if name in {"open", "high", "low", "close", "volume"}:
            offset = args[0] if args else 0
            if index < offset:
                raise EvaluationUnavailable("WARMUP_REQUIRED", "bar offset exceeds available history")
            return finite(self.bars[index - offset].get(name))
        period = args[0]
        required = period + (1 if name in {"rsi", "atr"} else 0)
        if index + 1 < required:
            raise EvaluationUnavailable("WARMUP_REQUIRED", f"{name}({period}) needs {required} closed bars")
        key = (name, period)
        if key not in self._cache:
            n = len(self.bars)
            self.spend(n * 4)
            cached=self.vector_store.get(key) if self.vector_store is not None else None
            if cached is not None:
                if not isinstance(cached,list) or len(cached)!=n:
                    raise EvaluationUnavailable('INDICATOR_CACHE_INVALID','indicator vector scope is invalid')
                self._cache[key]=cached
                return finite(cached[index])
            close = [finite(bar["close"]) for bar in self.bars]
            values: list[float | None] = [None] * n
            if name == "sma":
                total = sum(close[:period])
                values[period - 1] = total / period
                for i in range(period, n):
                    total += close[i] - close[i - period]
                    values[i] = total / period
            elif name == "ema":
                current = sum(close[:period]) / period
                values[period - 1] = current
                alpha = 2 / (period + 1)
                for i in range(period, n):
                    current += alpha * (close[i] - current)
                    values[i] = current
            else:
                if name == "atr":
                    changes = [max(finite(self.bars[i]["high"]) - finite(self.bars[i]["low"]),
                        abs(finite(self.bars[i]["high"]) - close[i-1]), abs(finite(self.bars[i]["low"]) - close[i-1])) for i in range(1, n)]
                    current = sum(changes[:period]) / period
                    values[period] = current
                    for i in range(period + 1, n):
                        current = (current * (period - 1) + changes[i-1]) / period
                        values[i] = current
                elif name == "rsi":
                    changes = [close[i] - close[i-1] for i in range(1, n)]
                    gain = sum(max(change, 0) for change in changes[:period]) / period
                    loss = sum(max(-change, 0) for change in changes[:period]) / period
                    def score():
                        return 50.0 if gain == loss == 0 else 100.0 if loss == 0 else 100 - 100 / (1 + gain / loss)
                    values[period] = score()
                    for i in range(period + 1, n):
                        gain = (gain * (period - 1) + max(changes[i-1], 0)) / period
                        loss = (loss * (period - 1) + max(-changes[i-1], 0)) / period
                        values[i] = score()
                else:
                    raise ValueError("unsupported indicator")
            self._cache[key] = values
            if self.vector_store is not None:self.vector_store.set(key,values)
        return finite(self._cache[key][index])


_NUMERIC = {"add": operator.add, "sub": operator.sub, "mul": operator.mul,
            "div": operator.truediv, "mod": operator.mod, "pow": operator.pow}
_COMPARISON = {"eq": operator.eq, "ne": operator.ne, "gt": operator.gt,
               "ge": operator.ge, "lt": operator.lt, "le": operator.le}


def interpret(expression: dict, context: ReadOnlyContext, index: int) -> float | bool:
    context.spend()
    op, args = expression["op"], expression.get("args", [])
    def evaluate(node, at=index):
        return interpret(node, context, at)
    if op == "constant":
        return expression["value"]
    if op == "context":
        return context.value(expression["name"], args, index)
    if op == "cross":
        left, right = evaluate(args[0]), evaluate(args[1])
        previous_left, previous_right = evaluate(args[0], index - 1), evaluate(args[1], index - 1)
        return (previous_left <= previous_right and left > right) if expression["name"] == "crosses_above" else (previous_left >= previous_right and left < right)
    if op == "and":
        return all(evaluate(node) for node in args)
    if op == "or":
        return any(evaluate(node) for node in args)
    if op == "not":
        return not evaluate(args[0])
    if op in {"neg", "pos"}:
        return finite((-1 if op == "neg" else 1) * evaluate(args[0]))
    if op in _NUMERIC:
        try:
            return finite(_NUMERIC[op](evaluate(args[0]), evaluate(args[1])))
        except (ZeroDivisionError, OverflowError, ValueError, TypeError) as exc:
            if isinstance(exc, EvaluationUnavailable):
                raise
            raise EvaluationUnavailable("NUMERIC_UNAVAILABLE", "arithmetic result is undefined") from exc
    if op == "compare":
        values = [evaluate(node) for node in args]
        return all(_COMPARISON[name](values[i], values[i+1]) for i, name in enumerate(expression["operators"]))
    raise ValueError("unsupported IR operation")


def evaluate_definition(definition: dict, bars: tuple[dict, ...], *, quantity: float, cash: float, budget: int = 500_000,
                        factor_values:dict | None=None, vector_store=None) -> dict:
    evaluator = PreparedStrategy(definition, bars, budget=budget, factor_values=factor_values,vector_store=vector_store)
    return evaluator.evaluate(len(bars)-1, quantity=quantity, cash=cash)


class PreparedStrategy:
    """Compile once; causal indicators are cached across sequential replay decisions."""

    def __init__(self, definition, bars, *, budget=500_000, factor_values=None, vector_store=None):
        self.definition = definition
        self.context = ReadOnlyContext(bars, 0, budget, factor_values=factor_values or {})
        self.context.vector_store=vector_store
        self.ir = prepare_definition(definition, bars)

    def evaluate(self, index, *, quantity, cash):
        if type(index) is not int or not 0 <= index < len(self.context.bars):
            raise ValueError("strategy decision index is outside its market history")
        quantity, cash = finite(quantity), finite(cash)
        self.context.quantity = quantity
        return evaluate_prepared(self.definition, self.ir, self.context, index, quantity, cash)


def prepare_definition(definition, bars):
    if not bars or len(bars) > 50_000:
        raise ValueError("evaluation requires 1 to 50000 closed bars")
    compiled = {name: compile_expression(definition["rules"][name], expected="bool")
                for name in ("entry_long", "exit_long", "entry_short", "exit_short")}
    protection = {name: None if definition["order_template"].get(name) is None else compile_expression(definition["order_template"][name], expected="number")
                  for name in ("stop_loss_price", "take_profit_price", "limit_price")}
    if definition["order_template"].get("order_type") == "LIMIT" and protection["limit_price"] is None:
        raise ValueError("LIMIT evaluation requires an explicit limit_price expression")
    return {"version": IR_VERSION, "rules": compiled, "protection": protection}


def evaluate_prepared(definition, ir, context, index, quantity, cash):
    compiled, protection = ir["rules"], ir["protection"]
    base = {"evaluator_version": EVALUATOR_VERSION, "semantics_version": SEMANTICS_VERSION,
            "expression_ir_hash": hashlib.sha256(json.dumps(ir, sort_keys=True).encode()).hexdigest(),
            "stop_loss_price": None, "take_profit_price": None, "limit_price": None, "target_exposure": None,
            "order_quantity": None, "channel": "RESEARCH"}
    try:
        if not getattr(context, "_factor_charged", False):
            context.spend(sum(len(values)*8 for values in context.factor_values.values()))
            context._factor_charged = True
        rules = {name: bool(interpret(node, context, index)) for name, node in compiled.items()}
        close = context.value("close", [], index)
        if close <= 0:
            raise EvaluationUnavailable("NUMERIC_UNAVAILABLE", "decision price must be positive")
        equity = finite(cash) + quantity * close
        if equity <= 0:
            raise EvaluationUnavailable("NUMERIC_UNAVAILABLE", "position context must have positive equity")
        current = quantity * close / equity
        exposure = finite(definition["portfolio"]["target_exposure"])
        action, target = "HOLD", max(-exposure, min(exposure, current))
        if quantity > 0 and rules["exit_long"]:
            action, target = "EXIT_LONG", 0.0
        elif quantity < 0 and rules["exit_short"]:
            action, target = "EXIT_SHORT", 0.0
        elif rules["entry_long"] and rules["entry_short"]:
            action, target = "ENTRY_CONFLICT", 0.0
        elif rules["entry_long"]:
            action, target = "ENTER_LONG", exposure
        elif rules["entry_short"] and definition["portfolio"]["allow_short"]:
            action, target = "ENTER_SHORT", -exposure
        elif rules["entry_short"]:
            action = "SHORT_DISABLED"
        prices = {name: None if node is None else finite(interpret(node, context, index)) for name, node in protection.items()}
        for name, price in prices.items():
            if price is not None and price <= 0:
                raise EvaluationUnavailable("INVALID_PROTECTION", f"{name} must be positive or null")
        if target:
            stop, take = prices["stop_loss_price"], prices["take_profit_price"]
            if ((stop is not None and (stop >= close if target > 0 else stop <= close))
                    or (take is not None and (take <= close if target > 0 else take >= close))):
                raise EvaluationUnavailable("INVALID_PROTECTION", "protection prices conflict with target direction")
        else:
            prices["stop_loss_price"] = prices["take_profit_price"] = None
        return {**base, "state": "SUCCEEDED", "action": action, "target_exposure": target,
                "rules": rules, **prices, "operations": context.operations}
    except EvaluationUnavailable as exc:
        return {**base, "state": "UNAVAILABLE", "reason": exc.code, "message": str(exc), "operations": context.operations}
