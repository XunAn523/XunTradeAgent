"""Ordered feature/operator manifests with actual implementation digests."""
from copy import deepcopy
import hashlib
from pathlib import Path

from pydantic import TypeAdapter
from platforms.factor_hub.domain.mining_contracts import ENGINE_ID, canonical_hash, TemplateSpec, Window


_VERSION = "template-evaluator-v1"
_IMPLEMENTATION_HASH = hashlib.sha256(Path(__file__).with_name("formula_evaluator.py").read_bytes().replace(b"\r\n", b"\n")).hexdigest()
_FEATURES = [{"name": name, "field": name.lower(), "type": "finite-float64",
              "dimension": "volume" if name == "VOLUME" else "price", "missing": "invalid-mask"}
             for name in ("OPEN", "HIGH", "LOW", "CLOSE", "VOLUME")]
_OPERATORS = [
    {"name": "MOMENTUM", "parameters": ["window"], "formula": "close[t]/close[t-window]-1", "lookback": "window+1"},
    {"name": "EMA_SPREAD", "parameters": ["fast", "slow"], "formula": "(ema_fast[t]-ema_slow[t])/ema_slow[t]", "seed": "SMA", "lookback": "max(fast,slow)"},
    {"name": "MEAN_REVERSION", "parameters": ["window"], "formula": "-(close[t]/sma_window[t]-1)", "lookback": "window"},
    {"name": "VOLATILITY", "parameters": ["window"], "formula": "population_std(simple_returns_window)", "lookback": "window+1"},
    {"name": "PRICE_VOLUME", "parameters": ["window"], "formula": "momentum_window[t]*(volume[t]/sma_volume_window[t]-1)", "lookback": "window+1"},
]


def registry_manifest(engine_id=ENGINE_ID) -> dict:
    if engine_id=='alpha_master_rl_qualified_v1':
        from platforms.factor_hub.domain.alpha_qualified import manifest
        return manifest()
    if engine_id=='factor_combination_v1':
        from platforms.factor_hub.domain.factor_combination import manifest
        return manifest()
    if engine_id!=ENGINE_ID:raise ValueError('Unknown registered factor engine')
    features = {"version": "features-v1", "features": deepcopy(_FEATURES)}
    operators = {"version": "operators-v1", "operators": deepcopy(_OPERATORS),
        "implementation_sha256": _IMPLEMENTATION_HASH, "evaluator_version": _VERSION,
        "parameter_policy": {"window": TypeAdapter(Window).json_schema(),
                             "ema_constraint": "fast < slow", "output_dimension": "dimensionless"},
        "numeric_policy": {"epsilon": 1e-12, "division_by_zero": "invalid-mask", "warmup": "invalid-mask",
                           "maximum_absolute_input": "1e100",
                           "constant": "valid-value-independent-evaluation-required", "missing_ema": "invalidate-remainder"}}
    return {"feature_registry": features, "feature_hash": canonical_hash(features),
            "operator_registry": operators, "operator_hash": canonical_hash(operators)}


def make_formula(kind: str, parameters: dict[str, int]) -> dict:
    manifest = registry_manifest()
    definition = {"engine_id": ENGINE_ID, "evaluator_version": _VERSION, "kind": kind,
                  "parameters": parameters, "feature_hash": manifest["feature_hash"], "operator_hash": manifest["operator_hash"]}
    return validate_formula_definition(definition)


def validate_formula_definition(definition: dict) -> dict:
    if definition.get('engine_id')=='alpha_master_rl_qualified_v1':
        from platforms.factor_hub.domain.alpha_qualified import validate
        return validate(definition)
    if definition.get('engine_id')=='factor_combination_v1':
        from platforms.factor_hub.domain.factor_combination import validate
        return validate(definition)
    required = {"engine_id", "evaluator_version", "kind", "parameters", "feature_hash", "operator_hash"}
    if set(definition) != required or definition["engine_id"] != ENGINE_ID or definition["evaluator_version"] != _VERSION:
        raise ValueError("unknown formula engine, version or fields")
    parameters = definition["parameters"]
    if not isinstance(parameters, dict) or any(type(value) is not int for value in parameters.values()):
        raise ValueError("formula parameters must be literal integers")
    TemplateSpec(kind=definition["kind"], parameters={key: (value,) for key, value in parameters.items()})
    if definition["kind"] == "EMA_SPREAD" and parameters["fast"] >= parameters["slow"]:
        raise ValueError("EMA_SPREAD requires fast < slow")
    manifest = registry_manifest()
    if definition["feature_hash"] != manifest["feature_hash"] or definition["operator_hash"] != manifest["operator_hash"]:
        raise ValueError("formula registry is not compatible with this evaluator")
    return deepcopy(definition)


def formula_identity(definition: dict) -> str:
    return canonical_hash(validate_formula_definition(definition))


def formula_text(definition: dict) -> str:
    definition = validate_formula_definition(definition)
    if definition['engine_id']=='alpha_master_rl_qualified_v1':return 'ALPHA_RPN('+' '.join(definition['tokens'])+')'
    if definition['engine_id']=='factor_combination_v1':return 'FACTOR_COMBINATION('+','.join(map(str,definition['weights']))+')'
    return definition["kind"] + "(" + ",".join(f"{key}={value}" for key, value in sorted(definition["parameters"].items())) + ")"
