"""Pure receipt tests. All call records, including positive controls, are simulated."""
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.application.loop_acceptance import (
    latest_cycle_includes, pa_stage_gate, proposal_gate, proposal_lineage,
)


def receipt(origin):
    result_id, call_id = uuid4(), uuid4()
    step = {"references": {"role_result_id": str(result_id), "role_result_hash": "b" * 64}}
    response = {"proposals": [{"fixture": True}]}
    metadata = {"model_call_id": str(call_id), "proposal_origin": origin,
                "model_response_hash": canonical_hash(response)}
    return dict(result_id=result_id, result=step, receipt_hash=canonical_hash(step),
                result_hash="b" * 64, metadata=metadata, metadata_hash=canonical_hash(metadata),
                call_id=call_id, state="SUCCEEDED", origin=origin, completed_at=datetime.now(timezone.utc),
                response=response, response_hash=canonical_hash(response))


def test_mixed_or_incomplete_proposal_evidence_cannot_pass():
    row = receipt("LLM_API")
    assert proposal_gate([row])["state"] == "PASS"
    for rows in ([], [dict(row, call_id=None)], [dict(row, state="UNKNOWN")],
                 [row, receipt("DETERMINISTIC_FIXTURE")], [dict(row, completed_at=None)]):
        assert proposal_gate(rows)["state"] == "WAIT"


@pytest.mark.parametrize("field", ["call_id", "result_id", "metadata_hash", "response_hash", "origin"])
def test_changed_model_or_result_identity_fails(field):
    row = receipt("LLM_API")
    row[field] = "changed"
    with pytest.raises(ValueError, match="A_PROPOSAL"):
        proposal_gate([row])


def test_roundtrip_requires_the_selected_run_in_the_last_complete_cycle():
    def fill(run, side):
        return {"plan_run": run, "side": side, "quantity": 10}
    fills = [fill("first", "BUY"), fill("first", "SELL"), fill("open", "BUY"), fill("close", "SELL")]
    assert not latest_cycle_includes(fills, "first")
    assert not latest_cycle_includes(fills, "idle")
    assert latest_cycle_includes(fills, "open")
    assert latest_cycle_includes(fills, "close")
    assert not latest_cycle_includes(fills[:-1], "open")
    assert not latest_cycle_includes(fills + [fill(None, "BUY")], "open")


async def test_successful_pa_transport_without_two_accepted_stages_waits():
    from unittest.mock import AsyncMock
    calls = [dict(state="SUCCEEDED", stage=s, response={}, response_hash=canonical_hash({}))
             for s in ("DIAGNOSIS", "DECISION")]
    points = [{"fixture": True}]
    analytics = AsyncMock()
    analytics.read_points.return_value = points
    accepted = [dict(stage=c["stage"], projection_id=uuid4(), metadata={}, metadata_hash=canonical_hash({}),
                     result_hash=canonical_hash({"series": {"stages": points}})) for c in calls]
    for rows in ([], accepted[:1]):
        assert (await pa_stage_gate(calls, rows, analytics))["state"] == "WAIT"
    assert (await pa_stage_gate(calls, accepted, analytics))["state"] == "PASS"
    analytics.read_points.return_value = [{}]
    with pytest.raises(ValueError, match="PA_ANALYSIS_CH_IDENTITY"):
        await pa_stage_gate(calls, accepted, analytics)


@pytest.mark.parametrize("origin,expected", [("LLM_API", "PASS"), ("DETERMINISTIC_FIXTURE", "WAIT")])
async def test_frozen_combination_only_inherits_a_verified_parent(origin, expected):
    parent, child = receipt(origin), receipt("FROZEN_PARENT_COMPONENTS")
    body = {"action": "COMBINATION", "parent_role_result_hash": parent["result_hash"],
            "parent_model_call_id": str(parent["call_id"]), "source_proposals": parent["response"]["proposals"]}
    link = dict(body=body, body_hash=canonical_hash(body), parent_run_id="parent")
    child.update(call_id=None, response=None, response_hash=None)
    child["metadata"].update(runtime_successor_hash=link["body_hash"], model_call_id=None,
                             parent_role_result_hash=parent["result_hash"], parent_model_call_id=str(parent["call_id"]))
    child["metadata_hash"] = canonical_hash(child["metadata"])

    class Conn:
        async def fetch(self, query, key):
            return [parent if key == "parent" else child]

        async def fetchrow(self, query, key, tenant):
            return link if key == "child" else None

    assert (await proposal_lineage(Conn(), "child"))["state"] == expected
    child["metadata"]["model_response_hash"] = "wrong"
    child["metadata_hash"] = canonical_hash(child["metadata"])
    with pytest.raises(ValueError, match="A_FROZEN_PROPOSALS_DIFFER"):
        await proposal_lineage(Conn(), "child")
