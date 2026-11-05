from copy import deepcopy
from uuid import uuid4

import pytest

from apps.api.tests.test_user_strategy_authoring_api import _source
from platforms.strategy_hub.domain.evaluator import evaluate_definition
from platforms.strategy_hub.domain.python_dsl import validate_python_strategy


def source(reference=None):
    reference=reference or {"factor_id":str(uuid4()),"revision":1}
    return _source().replace('inputs={"ema_fast": 6, "ema_slow": 20}',"inputs="+repr({"factors":{"alpha":reference}})).replace(
        "ctx.close > ctx.ema(20)","ctx.factor('alpha') > ctx.factor('alpha', 1)").replace("ctx.close < ctx.ema(20)","ctx.factor('alpha') < -1")


def test_factor_expressions_are_typed_versioned_and_read_explicit_supplied_values():
    compiled=validate_python_strategy(source())
    assert compiled.valid
    definition=compiled.canonical_definition
    assert definition["runtime_contract"]["expression_version"]=="strategy-expression-v2"
    bars=tuple({"close":"10"} for _ in range(3))
    result=evaluate_definition(definition,bars,quantity=0,cash=1000,factor_values={"alpha":[0.1,0.2,0.3]})
    assert result["state"]=="SUCCEEDED" and result["target_exposure"]==0.2 and result["order_quantity"] is None
    missing=evaluate_definition(definition,bars,quantity=0,cash=1000)
    assert missing["state"]=="UNAVAILABLE" and missing["reason"]=="FACTOR_VALUE_UNAVAILABLE"
    warmup=evaluate_definition(definition,bars,quantity=0,cash=1000,factor_values={"alpha":[None,None,None]})
    assert warmup["reason"]=="FACTOR_VALUE_UNAVAILABLE"
    budget=evaluate_definition(definition,bars,quantity=0,cash=1000,budget=1,factor_values={"alpha":[1,2,3]})
    assert budget["reason"]=="BUDGET_EXCEEDED"


@pytest.mark.parametrize("reference",[
    {"factor_id":"not-an-id","revision":1},{"factor_id":str(uuid4()),"revision":"latest"},
    {"factor_id":str(uuid4()),"revision":True},{"factor_id":str(uuid4()),"revision":0},
    {"factor_id":str(uuid4()),"revision":1,"engine_id":"unknown"},
])
def test_factor_declarations_reject_implicit_or_unversioned_references(reference):
    assert not validate_python_strategy(source(reference)).valid


@pytest.mark.parametrize("expression",["ctx.factor('undeclared') > 0","ctx.factor('alpha', -1) > 0",
    "ctx.factor('alpha', 1001) > 0","ctx.factor(ctx.close) > 0","ctx.factor('alpha', 1.5) > 0"])
def test_factor_expression_alias_offset_and_argument_capabilities_are_checked(expression):
    assert not validate_python_strategy(source().replace("ctx.factor('alpha') > ctx.factor('alpha', 1)",expression)).valid


def test_protection_expressions_must_also_declare_factor_aliases():
    text=source().replace("stop_loss_price=None","stop_loss_price=\"ctx.factor('missing')\"")
    assert not validate_python_strategy(text).valid
