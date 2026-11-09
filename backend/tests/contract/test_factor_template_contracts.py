from copy import deepcopy
from uuid import uuid4

import pytest
from pydantic import ValidationError

from platforms.factor_hub.domain.mining_contracts import MiningRequest, canonical_hash, PublishRevision
from platforms.factor_hub.domain.formula_evaluator import evaluate_formula
from platforms.factor_hub.domain.registry import make_formula, formula_identity, registry_manifest
from platforms.factor_hub.domain.template_search import search_templates, template_count


def request(**changes):
    return MiningRequest.model_validate({"snapshot_id": str(uuid4()), "research_series_id": "contract-fixture",
        "templates": [{"kind": "MOMENTUM", "parameters": {"window": [2, 3]}}], **changes})


def bars(values=(1, 2, 4, 8, 16, 20)):
    return tuple({"open": value, "high": value+1, "low": max(0.01, value-1), "close": value,
                  "volume": value} for value in values)


def test_two_window_search_is_finite_and_initially_unvalidated():
    config = request()
    result = search_templates(config, bars())
    assert template_count(config) == result["attempt_count"] == 2
    assert {item["formula"] for item in result["attempts"]} == {"MOMENTUM(window=2)", "MOMENTUM(window=3)"}
    assert all(item["state"] == "CANDIDATE" and item["validation_state"] == "NOT_RUN" for item in result["attempts"])


def test_duplicates_invalid_attempts_and_budget_are_counted():
    config = request(templates=[{"kind": "MOMENTUM", "parameters": {"window": [2, 2, 3]}},
                               {"kind": "EMA_SPREAD", "parameters": {"fast": [5], "slow": [3]}}])
    result = search_templates(config, bars())
    assert result["attempt_count"] == 4
    assert [item["state"] for item in result["attempts"]] == ["CANDIDATE", "STRUCTURAL_DUPLICATE", "CANDIDATE", "INVALID"]
    limited = search_templates(request(budget={"max_attempts": 1}), bars())
    assert limited["state"] == "BUDGET_EXHAUSTED" and limited["attempt_count"] == 1
    cancelled = search_templates(request(), bars(), cancelled=lambda: True)
    assert cancelled["state"] == "CANCELLED" and not cancelled["attempts"]
    low_memory = search_templates(request(), bars(), memory_check=lambda _: False)
    assert low_memory["state"] == "BUDGET_EXHAUSTED" and not low_memory["attempts"]


@pytest.mark.parametrize("kind,parameters,index,expected", [
    ("MOMENTUM", {"window": 2}, 2, 3),
    ("EMA_SPREAD", {"fast": 2, "slow": 3}, 2, 5/14),
    ("MEAN_REVERSION", {"window": 2}, 1, -1/3),
    ("VOLATILITY", {"window": 2}, 2, 0),
    ("PRICE_VOLUME", {"window": 2}, 2, 1),
])
def test_templates_match_hand_calculated_values(kind, parameters, index, expected):
    result = evaluate_formula(make_formula(kind, parameters), bars())
    assert result.values[index] == pytest.approx(expected)
    assert not result.valid_mask[0]


def test_formula_replay_and_future_change_do_not_retrain_or_change_past():
    formula = make_formula("EMA_SPREAD", {"fast": 2, "slow": 3})
    first = evaluate_formula(formula, bars())
    second = evaluate_formula(deepcopy(formula), bars((1, 2, 4, 8, 1600, 2000)))
    assert first.values[:4] == second.values[:4]
    assert evaluate_formula(formula, bars()) == first
    assert formula_identity(formula) != formula_identity(make_formula("MOMENTUM", {"window": 2}))


def test_order_and_implementation_proof_define_registry_compatibility():
    manifest = registry_manifest()
    modified = deepcopy(manifest["feature_registry"])
    modified["features"].reverse()
    assert canonical_hash(modified) != manifest["feature_hash"]
    assert len(manifest["operator_registry"]["implementation_sha256"]) == 64
    formula = make_formula("MOMENTUM", {"window": 2})
    formula["feature_hash"] = canonical_hash(modified)
    with pytest.raises(ValueError, match="not compatible"):
        evaluate_formula(formula, bars())
    formula["engine_id"] = "another-engine"
    with pytest.raises(ValueError, match="unknown formula engine"):
        evaluate_formula(formula, bars())


def test_missing_and_nonfinite_values_have_masks_not_fabricated_scores():
    rows = list(bars())
    rows[2] = {**rows[2], "close": "nan"}
    result = evaluate_formula(make_formula("MOMENTUM", {"window": 2}), tuple(rows))
    assert result.values[2] is None and result.values[4] is None
    rows = tuple({**row, "volume": None} for row in bars())
    result = evaluate_formula(make_formula("PRICE_VOLUME", {"window": 2}), rows)
    assert not any(result.valid_mask)


def test_request_identity_includes_execution_protocol_and_budget():
    config = request()
    assert config.request_hash() == MiningRequest.model_validate(config.canonical()).request_hash()
    changed = config.canonical()
    changed["execution"]["slippage_bps"] = "20"
    assert MiningRequest.model_validate(changed).request_hash() != config.request_hash()
    changed = config.canonical()
    changed["budget"]["max_attempts"] = 3
    assert MiningRequest.model_validate(changed).request_hash() != config.request_hash()


@pytest.mark.parametrize("changes", [
    {"contract_version": "unknown"}, {"mode": "CROSS_SECTIONAL"}, {"engine_id": "alpha_master_rl_v1"},
    {"snapshot_id": None}, {"budget": {"concurrency": 2}}, {"budget": {"max_seconds": float("nan")}},
    {"templates": [{"kind": "MOMENTUM", "parameters": {"window": [250]}}]},
    {"split": {"minimum_train": 4}},
])
def test_unsupported_protocol_or_incomplete_budget_rejects(changes):
    with pytest.raises(ValidationError):
        request(**changes)


def test_publication_contract_requires_exact_revision_report_and_research_channel():
    payload = {"factor_id": str(uuid4()), "revision": 1, "validation_report_id": str(uuid4())}
    assert PublishRevision.model_validate(payload).channel == "RESEARCH"
    for override in ({"revision": 0}, {"channel": "PAPER"}, {"validation_report_id": None}):
        with pytest.raises(ValidationError):
            PublishRevision.model_validate({**payload, **override})


def test_contract_validation_is_separate_from_verified_protocol_and_enabled_runtime():
    from fastapi.testclient import TestClient
    from apps.api.src.main import create_app
    with TestClient(create_app()) as client:
        body = request().canonical()
        response = client.post("/v1/factor-mining/validate-request", json=body)
        assert response.status_code == 200 and response.json()["configured_attempts"] == 2
        assert response.json()["formal_mining_enabled"] is False
        assert response.json()['validation_only'] and response.json()['formal_protocol_supported']
        bad = client.post("/v1/factor-mining/validate-request", json={**body, "engine_id": "unknown"})
        assert bad.status_code == 422
        capabilities = client.get("/v1/factor-mining/capabilities").json()
        assert capabilities["registry"] == registry_manifest()
        assert capabilities['formal_protocol_supported'] and not capabilities['formal_mining_enabled']
        assert capabilities['engines'][0]['protocol_status']=='PASSED'
        assert capabilities['runtime_policy']=='owned-process-db-clock-admission-v3'
        assert next(e for e in capabilities['engines'] if e['engine_id']=='alpha_master_rl_v1')['protocol_status']=='NOT_ENABLED'
        assert next(e for e in capabilities['engines'] if e['engine_id']=='alpha_master_rl_qualified_v1')['protocol_status']=='QUALIFIED_SUBSET_V1'


def test_execution_contract_bounds_prevent_unbounded_precision_and_unsupported_market_rules():
    from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
    for changes in ({"quantity_step": "1"}, {"cash_precision": "1e-1000000"}, {"commission_rate": "NaN"}):
        with pytest.raises(ValidationError):
            ExecutionConfig.model_validate(changes)


@pytest.mark.parametrize('value',[' ', 'study\0poison', '\ud800'])
def test_contract_metadata_rejects_nonportable_strings_before_postgres(value):
    with pytest.raises(ValidationError):
        request(research_series_id=value)
