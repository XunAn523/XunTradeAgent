from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.application.memory_a import collect


NOW = datetime(2026, 11, 25, 9, tzinfo=timezone.utc)
RUN = str(uuid4())
ROLES = ("ENTRY", "EXIT", "TAKE_PROFIT", "STOP_LOSS")
TRAIN = "TRAIN_AND_SELECTION_ONLY"
RUNTIME = "RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT"
SCOPE = {"snapshot_hash": "s" * 64, "plan_hash": "p" * 64}
PRIVATE = "PRIVATE_FORMULA_PROMPT_ORDER_ACCOUNT"


def _seal(row):
    for name, digest in (("metadata", "metadata_hash"), ("result", "receipt_hash"), ("delivery", "delivery_hash")):
        row[digest] = canonical_hash(row[name])
    return row


def _row(stage, body, refs):
    return _seal({
        **SCOPE, "stage": stage, "generation": 0, "completed_at": NOW, "result_id": stage,
        "result_hash": canonical_hash([stage]), "metadata": body,
        "result": {"disposition": "ADVANCE", "reason": PRIVATE, "references": refs},
        "delivery": {"provider_id": "parquet_replay", "data_origin": "OWNED_SYNTHETIC",
                     "frozen_allowed_uses": ["FACTOR", "BACKTEST", "PAPER"], "checked_for_use": "FACTOR",
                     "end_at": NOW.isoformat(), "checked_at": NOW.isoformat()},
        "set_id": "set", "role_result_id": "FACTOR_SEARCH", "bundles": ["bundle"],
        "bundle_id": "bundle-id", "binding_id": PRIVATE,
    })


def _chain():
    role_hash = canonical_hash(["FACTOR_SEARCH"])
    role = _row("FACTOR_SEARCH", {
        **SCOPE, "version": "workflow-role-factor-v1", "qualification": "SYNTHETIC_TECHNICAL_ONLY",
        "mapping_policy": "TRAIN_ONLY_NO_LABEL_FIT",
        "candidates": [{"role": r, "formula": PRIVATE, "name": PRIVATE, "hypothesis": PRIVATE,
                        "role_reports": {"train": {}, "selection": {}}} for r in ROLES],
    }, {"role_result_id": "FACTOR_SEARCH", "role_result_hash": role_hash})
    descriptor = {**SCOPE, "mapping_fit_scope": "TRAIN_ONLY", "scope": "SYNTHETIC_TECHNICAL",
                  "roles": {r: [{"mapping": PRIVATE}] for r in ROLES}}
    body = {**SCOPE, "version": "workflow-combination-set-v1", "scope": "SYNTHETIC_TECHNICAL",
            "role_result_hash": role_hash,
            "combinations": [{"descriptor": descriptor, "combination_hash": canonical_hash(descriptor)}]}
    combo = _row("COMBINATION", {}, {"combination_set_id": "set", "combination_set_hash": canonical_hash(body)})
    combo.update(combinations=body, combination_hash=canonical_hash(body))
    trial = {"bundle_hash": "bundle"}
    for phase in ("train", "selection"):
        trial[phase] = {"header": {"phase": phase, "scope": "SYNTHETIC_TECHNICAL", "bundle_hash": "bundle",
                                   "feedback_allowed": True, "orders": PRIVATE}, "qualification": {"passed": True}}
    backtest = _row("ASSEMBLY_BACKTEST", {
        **SCOPE, "version": "workflow-bundle-backtests-v1", "scope": "SYNTHETIC_TECHNICAL",
        "feedback_scope": TRAIN, "trials": [trial],
    }, {"bundle_backtest_result_id": "ASSEMBLY_BACKTEST", "bundle_backtest_result_hash": canonical_hash(["ASSEMBLY_BACKTEST"])})
    attribution = _row("ATTRIBUTION", {
        "version": "workflow-role-ablation-v1", "phase": "selection", "scope": TRAIN, "feedback_scope": TRAIN,
        "selected_bundle_hash": "bundle", "role_result_hash": role_hash, "backtest_result_hash": backtest["result_hash"],
        "decision": {"action": "FREEZE", "reason": PRIVATE},
    }, {"bundle_id": "bundle-id", "bundle_hash": "bundle", "attribution_result_hash": canonical_hash(["ATTRIBUTION"])})
    paper = _row("PAPER_RUNNING", {
        "version": "workflow-paper-runtime-window-v1", "scope": "OWNED_SYNTHETIC_PAPER_RUNTIME",
        "feedback_scope": RUNTIME, "feedback_allowed": True, "reconciled": True, "clock_evidence": "WALL_CLOCK_ONLY",
        "actual_session_count": 3, "end_close": NOW.isoformat(), "binding_id": PRIVATE, "bundle_hash": "bundle",
        "metrics": {"initial_equity": PRIVATE},
    }, {"binding_id": PRIVATE, "runtime_result_id": "PAPER_RUNNING", "runtime_result_hash": canonical_hash(["PAPER_RUNNING"])})
    plan = {"runtime_result_hash": paper["result_hash"], "scope": RUNTIME}
    contrast = _row("RECONCILIATION", {
        "version": "workflow-runtime-contrast-v1", "scope": RUNTIME, "bundle_hash": "bundle",
        "feedback_plan_hash": canonical_hash(plan), "decision": {"action": "OBSERVE", "scope": RUNTIME, "reason": PRIVATE},
    }, {"runtime_contrast_result_id": "RECONCILIATION", "runtime_feedback_plan_hash": canonical_hash(plan)})
    contrast.update(feedback=plan, feedback_hash=canonical_hash(plan), runtime_result_id="PAPER_RUNNING")
    return [role, combo, backtest, attribution, paper, contrast]


async def _read(rows):
    return await collect(AsyncMock(fetch=AsyncMock(return_value=rows)), RUN, NOW)


async def test_closed_vocabulary_and_stable_revision():
    rows = _chain()
    docs = await _read(rows)
    assert [d["kind"] for d in docs] == ["factor", "combination", "attribution", "close"]
    assert PRIVATE not in str(docs)
    assert "开仓" in docs[0]["text"] and "冻结" in docs[2]["text"] and "证据不足" in docs[3]["text"]
    assert all(set(doc) == {"key", "kind", "title", "text", "path", "observed_at", "revision"} and
               doc["path"] == "/workflows" and len(doc["revision"]) == 64 for doc in docs)
    assert docs == await _read(rows)
    assert (await _read(rows[:3]))[-1]["revision"] != docs[2]["revision"]


@pytest.mark.parametrize("action,expected", [("FACTOR_SEARCH", "单因子挖掘"), ("COMBINATION", "多因子合成")])
async def test_refinement_requires_accepted_plan(action, expected):
    rows = _chain()[:4]
    entry = rows[-1]
    decision = {"action": action, "target_role": "STOP_LOSS"}
    entry["metadata"]["decision"] = decision
    plan = {**decision, "source_attribution_result_hash": entry["result_hash"], "feedback": {"scope": TRAIN}}
    entry.update(plan_id="p", refinement=plan, refinement_hash=canonical_hash(plan))
    entry["result"] = {"disposition": "REFINE_FACTORS" if action == "FACTOR_SEARCH" else "REFINE_COMBINATION",
                       "references": {"refinement_plan_id": "p", "refinement_plan_hash": canonical_hash(plan)}}
    _seal(entry)
    text = (await _read(rows))[-1]["text"]
    assert expected in text and "止损" in text
    entry["refinement"]["target_role"] = PRIVATE
    assert "尚无已接纳归因" in (await _read(rows))[-1]["text"]


@pytest.mark.parametrize("failure", ["digest", "future", "not_accepted", "cross_snapshot", "scope", "role", "origin"])
async def test_invalid_role_breaks_downstream_chain(failure):
    rows = _chain()
    row = rows[0]
    if failure == "digest":
        row["metadata_hash"] = "0" * 64
    else:
        if failure == "future":
            row["delivery"]["end_at"] = (NOW + timedelta(seconds=1)).isoformat()
        if failure == "not_accepted":
            row["result"]["disposition"] = "WAIT"
        if failure == "cross_snapshot":
            row["metadata"]["snapshot_hash"] = "x" * 64
        if failure == "scope":
            row["metadata"]["candidates"][0]["role_reports"]["holdout"] = PRIVATE
        if failure == "role":
            row["metadata"]["candidates"][0]["role"] = PRIVATE
        if failure == "origin":
            row["delivery"]["data_origin"] = "PUBLIC"
        _seal(row)
    assert not await _read(rows)


async def test_excludes_holdout_and_controlled_sessions():
    rows = _chain()
    rows[2]["metadata"]["trials"][0]["selection"]["header"]["phase"] = "holdout"
    _seal(rows[2])
    assert [d["kind"] for d in await _read(rows)] == ["factor", "combination"]
    rows = _chain()
    rows[-2]["metadata"]["clock_evidence"] = "CONTROLLED"
    _seal(rows[-2])
    assert [d["kind"] for d in await _read(rows)] == ["factor", "combination", "attribution"]
    with pytest.raises(ValueError):
        await collect(None, RUN, NOW.replace(tzinfo=None))
