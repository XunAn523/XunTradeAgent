"""Bounded, typed expression IR. No Python source is executed."""
from __future__ import annotations

import ast
import math


IR_VERSION = "strategy-expression-v2"
MAX_NODES = 128
MAX_DEPTH = 16
MAX_WINDOW = 1000
_FIELDS = {"open", "high", "low", "close", "volume", "position"}
_INDICATORS = {"ema", "sma", "atr", "rsi"}
_BINARY = {ast.Add: "add", ast.Sub: "sub", ast.Mult: "mul", ast.Div: "div", ast.Mod: "mod", ast.Pow: "pow"}
_COMPARE = {ast.Eq: "eq", ast.NotEq: "ne", ast.Gt: "gt", ast.GtE: "ge", ast.Lt: "lt", ast.LtE: "le"}


def compile_expression(value: str | bool | int | float, *, expected: str) -> dict:
    if isinstance(value, str):
        if len(value) > 6000:
            raise ValueError("expression source exceeds budget")
        try:
            node = ast.parse(value, mode="eval").body
        except (SyntaxError, RecursionError) as exc:
            raise ValueError("invalid expression syntax") from exc
        if isinstance(node, ast.Lambda):
            args = node.args
            if (len(args.args) != 1 or args.args[0].arg != "ctx" or args.posonlyargs
                    or args.kwonlyargs or args.defaults or args.vararg or args.kwarg):
                raise ValueError("rule lambda requires exactly ctx")
            node = node.body
    else:
        node = ast.Constant(value=value)
    if len(list(ast.walk(node))) > MAX_NODES:
        raise ValueError("expression node budget exceeded")

    def build(item: ast.AST, depth=0) -> dict:
        if depth > MAX_DEPTH:
            raise ValueError("expression depth budget exceeded")
        def child(part):
            return build(part, depth + 1)
        def typed(part, kind):
            result = child(part)
            if result["type"] != kind:
                raise ValueError(f"expression requires {kind}")
            return result
        if isinstance(item, ast.Constant) and type(item.value) in {bool, int, float}:
            if abs(item.value) > 1e12 or not math.isfinite(item.value):
                raise ValueError("constant is non-finite or outside numeric bounds")
            return {"op": "constant", "type": "bool" if type(item.value) is bool else "number", "value": item.value}
        if isinstance(item, ast.Attribute) and isinstance(item.value, ast.Name) and item.value.id == "ctx" and item.attr in _FIELDS:
            return {"op": "context", "type": "number", "name": item.attr, "args": []}
        if isinstance(item, ast.Call):
            if (not isinstance(item.func, ast.Attribute) or not isinstance(item.func.value, ast.Name)
                    or item.func.value.id != "ctx" or item.keywords):
                raise ValueError("only approved ctx methods without keywords are supported")
            name = item.func.attr
            if name=="factor":
                from platforms.strategy_hub.domain.factor_references import ALIAS
                if (not 1<=len(item.args)<=2 or not isinstance(item.args[0],ast.Constant)
                        or not isinstance(item.args[0].value,str) or not ALIAS.fullmatch(item.args[0].value)):
                    raise ValueError("factor requires a declared literal alias and optional bar offset")
                if len(item.args)==2 and (not isinstance(item.args[1],ast.Constant) or type(item.args[1].value) is not int or not 0<=item.args[1].value<=MAX_WINDOW):
                    raise ValueError("factor offset must be a literal integer in [0,1000]")
            elif name in _INDICATORS:
                if len(item.args) != 1 or not isinstance(item.args[0], ast.Constant) or type(item.args[0].value) is not int or not 1 <= item.args[0].value <= MAX_WINDOW:
                    raise ValueError("indicator period must be a literal integer in [1,1000]")
            elif name in _FIELDS:
                if len(item.args) > (0 if name == "position" else 1):
                    raise ValueError("invalid context field arguments")
                if item.args and (not isinstance(item.args[0], ast.Constant) or type(item.args[0].value) is not int or not 0 <= item.args[0].value <= MAX_WINDOW):
                    raise ValueError("bar offset must be a non-negative integer in [0,1000]")
            elif name in {"crosses_above", "crosses_below"}:
                if len(item.args) != 2:
                    raise ValueError("cross requires two numeric expressions")
                return {"op": "cross", "type": "bool", "name": name, "args": [typed(arg, "number") for arg in item.args]}
            else:
                raise ValueError(f"unsupported ctx method: {name}")
            return {"op": "context", "type": "number", "name": name, "args": [arg.value for arg in item.args]}
        if isinstance(item, ast.BoolOp):
            return {"op": "and" if isinstance(item.op, ast.And) else "or", "type": "bool", "args": [typed(part, "bool") for part in item.values]}
        if isinstance(item, ast.UnaryOp) and type(item.op) in {ast.Not, ast.USub, ast.UAdd}:
            kind = "bool" if isinstance(item.op, ast.Not) else "number"
            return {"op": {ast.Not: "not", ast.USub: "neg", ast.UAdd: "pos"}[type(item.op)], "type": kind, "args": [typed(item.operand, kind)]}
        if isinstance(item, ast.BinOp) and type(item.op) in _BINARY:
            if isinstance(item.op, ast.Pow) and (not isinstance(item.right, ast.Constant) or type(item.right.value) not in {int, float} or abs(item.right.value) > 8):
                raise ValueError("power exponent must be a literal within [-8,8]")
            return {"op": _BINARY[type(item.op)], "type": "number", "args": [typed(item.left, "number"), typed(item.right, "number")]}
        if isinstance(item, ast.Compare) and all(type(op) in _COMPARE for op in item.ops):
            return {"op": "compare", "type": "bool", "operators": [_COMPARE[type(op)] for op in item.ops],
                    "args": [typed(part, "number") for part in [item.left, *item.comparators]]}
        raise ValueError(f"unsupported expression node: {type(item).__name__}")

    result = build(node)
    if result["type"] != expected:
        raise ValueError(f"expression result must be {expected}")
    return result
