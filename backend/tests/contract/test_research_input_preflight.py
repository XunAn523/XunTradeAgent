from copy import deepcopy
from dataclasses import asdict

import pytest

from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.domain.research_input import InputProtocol, preflight


def fixture(count=300):
    bars = [bar.to_dict() for bar in AnalysisInputGateway._builtin_replay_bars("EQUITY:CN.SSE:600519", CanonicalTimeframe.D1, count)]
    return bars, [bar["open_time"] for bar in bars]


def test_next_open_label_matches_fixed_quarter_return_and_purges_boundaries():
    bars, calendar = fixture(40)
    bars[0]["open"], bars[1]["open"], bars[2]["open"] = "10", "12", "15"
    protocol = InputProtocol(warmup=1, minimum_train=4, minimum_validation=4, minimum_holdout=4, minimum_coverage=0.5)
    report = preflight(bars, calendar, protocol)
    first = report["segments"]["train"]["samples"][0]
    assert first["label"] == 0.25
    assert first["entry_at"] == bars[1]["open_time"] and first["exit_at"] == bars[2]["open_time"]
    assert first["signal_at"] == bars[0]["close_time"]
    assert any(row["reason"] == "LABEL_CROSSES_PARTITION" for row in report["excluded"])
    assert len([row for row in report["excluded"] if row["reason"] == "LABEL_EXIT_UNAVAILABLE"]) == 2
    for segment in report["segments"].values():
        if segment["end_exclusive"]:
            assert all(row["exit_at"] < segment["end_exclusive"] for row in segment["samples"])


def test_running_minimum_is_not_formal_research_sufficiency():
    bars, calendar = fixture(40)
    report = preflight(bars, calendar, InputProtocol())
    assert not report["formal_ready"] and "TRAIN_INSUFFICIENT_SAMPLES" in report["reasons"]
    assert "HOLDOUT_INSUFFICIENT_SAMPLES" in report["reasons"]


def test_warmup_and_horizon_change_protocol_identity_and_samples():
    bars, calendar = fixture()
    first = preflight(bars, calendar, InputProtocol())
    second = preflight(bars, calendar, InputProtocol(warmup=30, horizon=5))
    assert first["formal_ready"]
    assert first["protocol_hash"] != second["protocol_hash"]
    assert first["segments"]["train"]["effective_samples"] > second["segments"]["train"]["effective_samples"]


def test_missing_session_is_not_substituted_with_next_array_row():
    bars, calendar = fixture()
    missing = calendar[50]
    report = preflight(bars[:50] + bars[51:], calendar, InputProtocol())
    assert any(row["reason"] == "MISSING_TRADING_BAR" for row in report["excluded"])
    assert not any(row["entry_at"] == missing for row in report["segments"]["train"]["samples"])
    assert not preflight(bars, [], InputProtocol())["formal_ready"]


def test_final_holdout_changes_do_not_change_search_partitions():
    bars, calendar = fixture()
    first = preflight(bars, calendar, InputProtocol())
    changed = deepcopy(bars)
    for bar in changed[240:]:
        bar["open"] = str(float(bar["open"]) ** 3)
    second = preflight(changed, calendar, InputProtocol())
    assert first["segments"]["train"] == second["segments"]["train"]
    assert first["segments"]["validation"] == second["segments"]["validation"]
    assert first["segments"]["holdout"] != second["segments"]["holdout"]


def test_preliminary_warmup_data_is_not_silently_treated_as_available():
    bars, calendar = fixture()
    bars[48]["quality_status"] = "PRELIMINARY"
    report = preflight(bars, calendar, InputProtocol())
    assert any(row["calendar_index"] == 50 and row["reason"] == "INVALID_LABEL_INPUT" for row in report["excluded"])
