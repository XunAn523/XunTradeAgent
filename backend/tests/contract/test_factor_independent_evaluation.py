from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest

from platforms.factor_hub.domain.mining_contracts import ValidationProtocol, canonical_hash
from platforms.factor_hub.domain.research_input import InputProtocol, preflight
from platforms.factor_hub.domain.evaluation import (
    time_series_ic, selection_evaluation, independent_validation, compare_duplicate,
)
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig


def fixture():
    start = datetime(2026, 1, 1, 1, 30, tzinfo=timezone.utc)
    bars = tuple({"instrument_id": "EQUITY:CN.SSE:600519", "timeframe": "1d",
        "open_time": (start+timedelta(days=i)).isoformat(), "close_time": (start+timedelta(days=i,hours=5)).isoformat(),
        "open": str(10+i/10), "high": str(11+i/10), "low": str(9+i/10), "close": str(10+i/10),
        "volume": "100000", "is_closed": True, "quality_status": "AVAILABLE"} for i in range(80))
    calendar = [bar["open_time"] for bar in bars]
    split = preflight(list(bars), calendar, InputProtocol(warmup=2,train_fraction=0.5,validation_fraction=0.25,
        minimum_train=4,minimum_validation=4,minimum_holdout=4,minimum_coverage=0.5))
    values = [float(i%8-4) for i in range(80)]
    # Controlled arithmetic fixture: correlation labels are deliberately known.
    for segment in split["segments"].values():
        for row in segment["samples"]:
            row["label"] = values[row["index"]]
    protocol = ValidationProtocol(evaluation_scope="TECHNICAL_TEST", minimum_net_return=-1)
    execution = ExecutionConfig(market="CONFIGURED_TEST", quantity_step="1", settlement_sessions=0,
        price_limit_rate=None, commission_rate="0", minimum_commission="0", sell_tax_rate="0", slippage_bps="0")
    return bars, calendar, split["segments"], values, protocol, execution


def freeze(bars, calendar, split, values, protocol, execution):
    return selection_evaluation(values[:60], {key: split[key] for key in ("train","validation")}, protocol,
        bars=bars[:60], execution=execution, expected_opens=calendar[:60])


def validate(bars, calendar, split, values, protocol, execution, frozen, **changes):
    return independent_validation(values=values, bars=bars, split=split, frozen=frozen, protocol=protocol,
        execution=execution, snapshot_hash="a"*64, preflight_ready=True, trial_count=10,
        expected_opens=calendar, expected_frozen_hash=canonical_hash(frozen), **changes)


def test_fixed_correlations_and_unavailable_values_are_explicit():
    result = time_series_ic([1,2,3,4],[2,4,6,8],list(range(4)))
    assert result["time_series_pearson_ic"] == result["time_series_spearman_ic"] == pytest.approx(1)
    assert result["metric_scope"] == "SINGLE_INSTRUMENT_TIME_SERIES"
    constant = time_series_ic([1]*4,[2,4,6,8],list(range(4)))
    assert constant["status"] == "CONSTANT_SERIES" and constant["time_series_pearson_ic"] is None
    insufficient = time_series_ic([1,2,None,4],[2,4,6,8],list(range(4)))
    assert insufficient["status"] == "INSUFFICIENT_PAIRS" and insufficient["paired_samples"] == 3


def test_duplicate_comparison_uses_common_mask_and_signed_correlation():
    report = compare_duplicate([1,2,3,4,None],[-2,-4,-6,-8,-10],list(range(5)),threshold=0.98,minimum_pairs=4)
    assert report["duplicate"] and report["time_series_pearson_ic"] == pytest.approx(-1)
    assert report["indices"] == [0,1,2,3] and report["comparison_segment"] == "validation"
    insufficient = compare_duplicate([1,None,3,4],[-2,-4,None,-8],list(range(4)),threshold=0.98,minimum_pairs=4)
    assert not insufficient["duplicate"] and insufficient["status"] == "INSUFFICIENT_PAIRS"


def test_selection_never_accepts_holdout_labels_and_freezes_train_only_fit():
    bars, calendar, split, values, protocol, execution = fixture()
    selected = freeze(bars,calendar,split,values,protocol,execution)
    assert selected["passed_selection"] and selected["mapping"]["status"] == "FROZEN"
    with pytest.raises(ValueError, match="must not receive holdout"):
        selection_evaluation(values,split,protocol,bars=bars,execution=execution,expected_opens=calendar)
    with pytest.raises(ValueError, match="data capability"):
        selection_evaluation(values,{key:split[key] for key in ("train","validation")},protocol,
                             bars=bars,execution=execution,expected_opens=calendar)
    changed = deepcopy(values)
    changed[60:] = [value*100000 for value in changed[60:]]
    assert freeze(bars,calendar,split,changed,protocol,execution) == selected


def test_independent_report_can_reject_a_successful_search_without_refitting():
    bars, calendar, split, values, protocol, execution = fixture()
    frozen = freeze(bars,calendar,split,values,protocol,execution)
    original = deepcopy(frozen)
    passed = validate(bars,calendar,split,values,protocol,execution,frozen)
    assert passed["passed"] and passed["trial_count"] == 10
    changed = deepcopy(split)
    for row in changed["holdout"]["samples"]:
        row["label"] *= -1
    rejected = validate(bars,calendar,changed,values,protocol,execution,frozen)
    assert not rejected["passed"] and "HOLDOUT_DIRECTION_FAILED" in rejected["reasons"]
    assert frozen == original and rejected["mapping"] == original["mapping"]


def test_fee_and_slippage_change_trading_scores_without_changing_raw_values_or_training_fit():
    bars, calendar, split, values, protocol, execution = fixture()
    original_values = list(values)
    low_cost = freeze(bars,calendar,split,values,protocol,execution)
    changed = execution.model_copy(update={"slippage_bps": execution.slippage_bps+20})
    high_cost = freeze(bars,calendar,split,values,protocol,changed)
    assert low_cost["mapping"] == high_cost["mapping"] and values == original_values
    assert high_cost["validation_cost"]["metrics"]["total_return"] < low_cost["validation_cost"]["metrics"]["total_return"]


def test_corrupted_freeze_protocol_and_execution_are_rejected():
    bars, calendar, split, values, protocol, execution = fixture()
    frozen = freeze(bars,calendar,split,values,protocol,execution)
    damaged = deepcopy(frozen)
    damaged["mapping"]["direction"] *= -1
    with pytest.raises(ValueError,match="freeze hash mismatch"):
        independent_validation(values=values,bars=bars,split=split,frozen=damaged,protocol=protocol,execution=execution,
            snapshot_hash="a"*64,preflight_ready=True,trial_count=10,expected_opens=calendar,expected_frozen_hash=canonical_hash(frozen))
    with pytest.raises(ValueError,match="protocol changed"):
        validate(bars,calendar,split,values,protocol.model_copy(update={"minimum_net_return":0}),execution,frozen)
    with pytest.raises(ValueError,match="execution model changed"):
        validate(bars,calendar,split,values,protocol,execution.model_copy(update={"minimum_commission":execution.minimum_commission+5}),frozen)


def test_invalid_sample_capabilities_cannot_read_negative_or_duplicate_indices():
    for indices in ([-1,0,1,2],[0,0,1,2],[0,1,2,10]):
        with pytest.raises(ValueError,match="authorized data slice"):
            time_series_ic([1,2,3,4],[2,4,6,8],indices)


def test_all_constant_candidates_finish_search_with_zero_publishable_results():
    from platforms.factor_hub.domain.mining_contracts import MiningRequest
    from platforms.factor_hub.domain.template_search import search_templates
    from uuid import uuid4
    bars, calendar, split, values, protocol, execution = fixture()
    constant_bars = tuple({**bar,"open":"10","high":"11","low":"9","close":"10","volume":"100000"} for bar in bars)
    request = MiningRequest(snapshot_id=uuid4(),research_series_id="constant-fixture")
    search = search_templates(request,constant_bars[:60])
    assert search["state"] == "SUCCEEDED" and search["attempt_count"] == 18
    reports = [selection_evaluation(row["values"],{key:split[key] for key in ("train","validation")},protocol,
        bars=constant_bars[:60],execution=execution,expected_opens=calendar[:60]) for row in search["attempts"] if row["state"] == "CANDIDATE"]
    assert reports and not any(report["passed_selection"] for report in reports)
    assert all("CONSTANT_SERIES" in report["reasons"] for report in reports)


def test_freeze_binds_selection_data_and_failed_preflight_does_not_score_holdout():
    bars, calendar, split, values, protocol, execution = fixture()
    frozen = freeze(bars,calendar,split,values,protocol,execution)
    altered = list(values)
    altered[10] += 1
    with pytest.raises(ValueError,match="selection input changed"):
        validate(bars,calendar,split,altered,protocol,execution,frozen)
    report = independent_validation(values=values,bars=bars,split=split,frozen=frozen,protocol=protocol,
        execution=execution,snapshot_hash="a"*64,preflight_ready=False,trial_count=10,
        expected_opens=calendar,expected_frozen_hash=canonical_hash(frozen))
    assert not report["passed"] and report["holdout"]["status"] == "NOT_ACCESSED"
