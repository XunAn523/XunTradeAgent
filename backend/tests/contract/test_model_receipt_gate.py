"""Pure receipt tests. All call records, including positive controls, are simulated."""
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.application.loop_acceptance import proposal_gate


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
