from copy import deepcopy

import pytest

from platforms.strategy_hub.domain.expressions import compile_expression
from platforms.strategy_hub.domain.evaluator import ReadOnlyContext, evaluate_definition, interpret


def bars(closes):
    return tuple({"open": value, "high": value + 1, "low": value - 1,
                  "close": value, "volume": 10} for value in closes)


def definition(**rules):
    return {"rules": {**dict.fromkeys(("entry_long", "exit_long", "entry_short", "exit_short"), False), **rules},
        "portfolio": {"target_exposure": 0.5, "allow_short": True},
        "order_template": {"stop_loss_price": None, "take_profit_price": None}}


@pytest.mark.parametrize("expression, expected", [
    ("ctx.sma(3)", 3), ("ctx.ema(3)", 3), ("ctx.atr(2)", 2),
    ("ctx.rsi(2)", 100), ("ctx.close(1)", 3), ("ctx.position()", 7),
])
def test_indicator_seed_and_numeric_contract(expression, expected):
    context = ReadOnlyContext(bars([1, 2, 3, 4]), 7)
    assert interpret(compile_expression(expression, expected="number"), context, 3) == pytest.approx(expected)


def test_wilder_rsi_losses_and_constant_window():
    node = compile_expression("ctx.rsi(2)", expected="number")
    assert interpret(node, ReadOnlyContext(bars([1, 2, 3, 2]), 0), 3) == 50
    assert interpret(node, ReadOnlyContext(bars([3, 3, 3]), 0), 2) == 50


def test_cross_and_future_mutation_preserve_historical_decision():
    node = compile_expression("lambda ctx: ctx.crosses_above(ctx.close, ctx.ema(2))", expected="bool")
    first = ReadOnlyContext(bars([3, 2, 1, 2, 3]), 0)
    second = ReadOnlyContext(bars([3, 2, 1, 2, 100000]), 0)
    assert interpret(node, first, 3) is True and interpret(node, second, 3) is True
    assert interpret(node, first, 2) is False


@pytest.mark.parametrize("expression", [
    '__import__("os").system("echo unexpected")', "ctx.__class__", "ctx.close[-1]",
    "ctx.ema(-1)", "ctx.ema(ctx.close)", "ctx.ema(1001)", "ctx.close(-1)",
    "ctx.close ** 1000000", "[value for value in ctx]", "lambda ctx, *args: True",
    "lambda ctx, /: True", "ctx.volume + True > 0", "1e1000 > 0", "9" * 1000,
])
def test_unsupported_or_unbounded_expressions_fail_before_execution(expression):
    with pytest.raises(ValueError):
        compile_expression(expression, expected="bool")


def test_node_budget_and_boolean_short_circuit():
    with pytest.raises(ValueError, match="budget"):
        compile_expression(" and ".join(["ctx.close > 0"] * 50), expected="bool")
    result = evaluate_definition(definition(entry_long="False and 1 / 0 > 0"), bars([2, 3]), quantity=0, cash=100)
    assert result["state"] == "SUCCEEDED" and result["target_exposure"] == 0


@pytest.mark.parametrize("rules,quantity,action,target", [
    ({"entry_long": True}, 0, "ENTER_LONG", 0.5),
    ({"entry_long": True, "exit_long": True, "entry_short": True}, 1, "EXIT_LONG", 0),
    ({"entry_short": True, "exit_short": True}, -1, "EXIT_SHORT", 0),
    ({"entry_long": True, "entry_short": True}, 0, "ENTRY_CONFLICT", 0),
    ({"entry_short": True}, 1, "ENTER_SHORT", -0.5),
])
def test_exit_priority_conflict_and_reversal(rules, quantity, action, target):
    result = evaluate_definition(definition(**rules), bars([10, 11]), quantity=quantity, cash=100)
    assert result["action"] == action and result["target_exposure"] == target
    assert result["order_quantity"] is None and "stop_loss_price" in result


@pytest.mark.parametrize("rule,budget,reason", [
    ("ctx.ema(20) > 0", 500000, "WARMUP_REQUIRED"),
    ("ctx.close / 0 > 0", 500000, "NUMERIC_UNAVAILABLE"),
    ("ctx.close > 0", 1, "BUDGET_EXCEEDED"),
])
def test_unavailable_results_carry_stable_reason(rule, budget, reason):
    result = evaluate_definition(definition(entry_long=rule), bars([10, 11]), quantity=0, cash=100, budget=budget)
    assert result["state"] == "UNAVAILABLE" and result["reason"] == reason
    assert result["target_exposure"] is None and result["stop_loss_price"] is None


def test_protection_direction_and_short_disabled_are_explicit():
    settings = definition(entry_long=True)
    settings["order_template"]["stop_loss_price"] = "ctx.close + 1"
    assert evaluate_definition(settings, bars([10, 11]), quantity=0, cash=100)["reason"] == "INVALID_PROTECTION"
    settings = definition(entry_short=True)
    settings["portfolio"]["allow_short"] = False
    result = evaluate_definition(settings, bars([10, 11]), quantity=0, cash=100)
    assert result["action"] == "SHORT_DISABLED" and result["target_exposure"] == 0


def test_publication_compiler_validates_expression_strings_and_unknown_fields():
    from apps.api.tests.test_user_strategy_authoring_api import _source
    from platforms.strategy_hub.domain.python_dsl import validate_python_strategy
    source = _source().replace("entry_long=lambda ctx: ctx.close > ctx.ema(20)", 'entry_long="ctx.ema(2000) > 0"')
    invalid = validate_python_strategy(source)
    assert not invalid.valid and any(issue["path"] == "rules.entry_long" for issue in invalid.errors)
    invalid = validate_python_strategy(_source().replace('inputs={', 'unsupported_option=True, inputs={'))
    assert not invalid.valid and any("unsupported strategy field" in issue["message"] for issue in invalid.errors)
