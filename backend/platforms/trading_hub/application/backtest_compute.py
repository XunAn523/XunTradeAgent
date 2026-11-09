"""Only registered formula and DSL interpreters may create replay decisions."""
from platforms.factor_hub.domain.evaluation import apply_mapping
from platforms.factor_hub.domain.registered_evaluation import evaluate_formula
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.strategy_hub.domain.evaluator import PreparedStrategy
from platforms.trading_hub.domain.backtest import replay
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig


def compute_backtest(prepared):
    bars = tuple(prepared["bars"])
    indices = prepared["indices"]
    config = ExecutionConfig.model_validate(prepared["execution"])
    request, resource = prepared["request"], prepared["resource"]
    selected = tuple(bars[i] for i in indices)
    if request["mode"] == "FACTOR":
        raw = evaluate_formula(resource["definition"],bars)
        targets = apply_mapping(list(raw.values),resource["mapping"])
        result = replay(selected,[targets[i] for i in indices],config=config,
            initial_position=request["initial_position"],expected_opens=prepared["expected_opens"])
        replay_proof = {"values_hash":canonical_hash(list(raw.values)),"mapping":resource["mapping"]}
    else:
        factors = {alias:list(evaluate_formula(item["definition"],bars).values) for alias,item in prepared["factors"].items()}
        evaluator = PreparedStrategy(resource["definition"],bars,budget=2_000_000,factor_values=factors)
        def decision(index,account):
            signal = evaluator.evaluate(indices[index],quantity=account.quantity,cash=account.cash)
            if signal.get("reason") == "BUDGET_EXCEEDED":
                raise ValueError("STRATEGY_OPERATION_BUDGET_EXCEEDED")
            return {**signal,"order_type":resource["definition"]["order_template"]["order_type"]}
        result = replay(selected,None,config=config,initial_position=request["initial_position"],
            expected_opens=prepared["expected_opens"],decision=decision)
        replay_proof = {"factor_references":{alias:item["reference"] for alias,item in prepared["factors"].items()},
                        "factor_values_hash":{alias:canonical_hash(values) for alias,values in factors.items()}}
    reference = prepared["reference_cost"]
    reproduction = None
    if reference is not None:
        fields = ("metrics","equity_curve","observations","trades","rejected","final_cash","final_position","final_available","sampling")
        differences = [key for key in fields if result.get(key) != reference.get(key)]
        reproduction = {"matched":not differences,"different_fields":differences,"original_engine":reference["engine_version"],
                        "original_report_hash":canonical_hash(reference)}
        if differences:
            raise ValueError("HOLDOUT_REPLAY_DIFFERS_FROM_FROZEN_COST_REPORT")
    return {"schema_version":"versioned-backtest-report-v1","request":request,"scope":prepared["scope_proof"],
        "snapshot":prepared["snapshot"],"resource":resource,"replay_proof":replay_proof,"reproduction":reproduction,**result}
