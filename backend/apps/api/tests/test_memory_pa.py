"""Pure PA memory boundary checks. Never call a model or an execution service."""
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.workflow_hub.application import memory_pa
from platforms.workflow_hub.domain.pa_plans import PAAutoPolicy

NOW = datetime(2025, 1, 1, tzinfo=timezone.utc)
LATER = NOW + timedelta(minutes=1)
SECRET = "private-marker-do-not-emit"


class Evidence:
    def __init__(self):
        self.run = dict(run_id=uuid4(), account_id=uuid4(), created_at=NOW, state_at=NOW,
                        state="WAITING_APPROVAL", mode="HUMAN_CONFIRMED", origin="LLM_API")
        self.diagnosis = dict(stage="DIAGNOSIS", direction="NEUTRAL", visible_at=NOW,
                              transport="LLM_API", result_hash="a" * 64, raw=SECRET)
        self.decision = dict(stage="DECISION", action="ENTER_LONG", visible_at=NOW, transport="LLM_API",
                             result_hash="b" * 64, revision=0, plan_at=NOW, expires=LATER.isoformat(),
                             approved_at=None, quantity=SECRET)
        self.reconciliation = None

    @asynccontextmanager
    async def acquire(self):
        yield self

    @asynccontextmanager
    async def transaction(self, *, isolation, readonly):
        assert readonly and isolation == "repeatable_read"
        yield

    async def fetchval(self, sql, cutoff):
        assert "transaction_timestamp" in sql
        return cutoff

    async def fetchrow(self, sql, identifier, tenant, cutoff):
        assert tenant == LOCAL_TENANT_ID and identifier == self.run["run_id"]
        if sql == memory_pa._RUN:
            return self.run
        assert sql == memory_pa._RECONCILIATION
        return self.reconciliation

    async def fetch(self, sql, identifier, tenant, cutoff):
        assert sql == memory_pa._STAGES and tenant == LOCAL_TENANT_ID and identifier == self.run["run_id"]
        return [self.diagnosis, self.decision]

    async def read(self, cutoff=NOW):
        facts = await memory_pa.collect(self, str(self.run["run_id"]), cutoff)
        assert SECRET not in repr(facts) and str(self.run["account_id"]) not in repr(facts)
        assert all(f["observed_at"] <= cutoff and f["path"] == "/research" for f in facts)
        return {f["kind"]: f["text"] for f in facts}


async def test_stage_provenance_and_no_trade():
    data = Evidence()
    assert "未决" in (await data.read())["decision"]
    assert "过期" in (await data.read(LATER))["decision"]
    data.decision.update(action="NO_TRADE", transport="DETERMINISTIC_FIXTURE")
    facts = await data.read()
    assert "真实模型调用" in facts["diagnosis"]
    assert "替身" in facts["decision"] and "NO_TRADE" in facts["decision"]
    data.decision["transport"] = None
    assert "decision" not in await data.read()
    data.run["origin"] = "DETERMINISTIC_FIXTURE"
    data.diagnosis["transport"] = None
    assert "替身" in (await data.read())["decision"]
    data.decision["action"] = SECRET
    assert "decision" not in await data.read()


async def test_missing_future_and_invalid_evidence_are_not_disclosed():
    data = Evidence()
    with pytest.raises(ValueError, match="AWARE"):
        await data.read(NOW.replace(tzinfo=None))
    data.reconciliation = dict(observed=LATER.isoformat(), visible_at=NOW, body_hash="c" * 64,
                               pending=True, review="REVIEW_MANUAL_EDITS")
    for change in (dict(visible_at=LATER), dict(visible_at=NOW, direction=SECRET),
                   dict(direction="BULLISH", transport=None)):
        data.diagnosis.update(change)
        assert set(await data.read()) == {"policy"}
    assert "未决" in (await data.read(LATER))["reconciliation"]
    data.reconciliation["pending"] = False
    assert "不能据此认定已平仓" in (await data.read(LATER))["reconciliation"]
    data.reconciliation["review"] = SECRET
    assert "reconciliation" not in await data.read(LATER)


async def test_policy_scope_proof_revocation_and_expiry():
    data = Evidence()
    run = data.run
    rule = PAAutoPolicy(account_id=run["account_id"], instrument_id="EQUITY:CN.SSE:600519",
                        model_configuration_hash="d" * 64, prompt_version=SECRET,
                        actions=("ENTER_LONG",), valid_until=LATER)
    body = rule.model_dump(mode="json")
    proof = dict(version="pa-auto-qualification-v1", account_id=str(rule.account_id),
                 scope="SYNTHETIC_PAPER_ONLY", passed=True, live_qualified=False,
                 prompt_version=SECRET, model_configuration_hash="d" * 64, valid_until=LATER.isoformat(),
                 artifacts=[dict(sha256="a" * 64, tests=1, failed=0, skipped=0)])
    run.update(mode="AUTO", body=body, policy_hash=canonical_hash(body), qualification=proof,
               qualification_hash=canonical_hash(proof), revoked_at=None, total=0,
               instrument_id=rule.instrument_id, model_configuration_hash="d" * 64, prompt_version=SECRET)
    assert "有效期内" in (await data.read())["policy"]
    assert "过期" in (await data.read(LATER))["policy"]
    run.update(total=1, last_at=NOW)
    assert "耗尽" in (await data.read())["policy"]
    run["revoked_at"] = NOW
    assert "撤销" in (await data.read())["policy"]
    run["instrument_id"] = "EQUITY:CN.SSE:600000"
    assert "policy" not in await data.read()
    run["instrument_id"] = rule.instrument_id
    proof["passed"] = False
    assert "policy" not in await data.read()
    run["qualification_hash"] = canonical_hash(proof)
    assert "policy" not in await data.read()
