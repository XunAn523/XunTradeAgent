"""No live model, ledger writes or real chat history."""
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from pydantic import ValidationError

from apps.api.src import review_memory
from apps.api.src.routers import chat

NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)
RUN = uuid4()


def fact(kind, *, delta=0, run=RUN):
    return dict(kind=kind, title=kind, observed_at=NOW + timedelta(seconds=delta),
                key=f"a:{run}:1:{kind}", revision="a" * 64, text=f"合成研究 {kind} {delta}")


def test_no_cross_run_future_or_other_mode_documents():
    docs = [fact("factor"), fact("factor", delta=-6), fact("combination", delta=1),
            fact("attribution", run=uuid4()), fact("decision"), fact("holdout"), fact("close")]
    hits = review_memory.rank(docs, "开仓因子", "A", str(RUN), NOW)
    assert hits == [docs[0], docs[-1]]


@pytest.mark.parametrize("payload", [
    {"tool": "memory"}, {"tool": "memory", "flow": "A"},
    {"tool": "memory", "flow": "B", "run_id": RUN},
    {"tool": "memory", "flow": "A", "run_id": RUN, "symbol": "600519"},
    {"tool": "knowledge", "flow": "A", "run_id": RUN},
    {"tool": "memory", "flow": "PA", "run_id": RUN, "as_of": NOW},
])
def test_scope_is_mandatory_and_server_owned(payload):
    with pytest.raises(ValidationError):
        chat.Question.model_validate(dict(engine="openai", question="复盘", **payload))


async def test_new_state_requires_a_new_read(monkeypatch):
    status = dict(cutoff=NOW, updated_at=NOW, state="RUNNING", stage="COMBINATION", reason=None)
    pool = SimpleNamespace(fetchrow=AsyncMock(side_effect=[status, dict(status, updated_at=NOW + timedelta(seconds=1))]))
    monkeypatch.setattr(review_memory.memory_a, "collect", AsyncMock(return_value=[fact("factor")]))
    assert await review_memory.review(pool, "A", RUN, "开仓") == []


async def test_stage_change_without_updated_at_is_not_a_stable_snapshot(monkeypatch):
    status = dict(cutoff=NOW, updated_at=NOW, state="ANALYZING", stage="DIAGNOSIS", reason=None)
    pool = SimpleNamespace(fetchrow=AsyncMock(side_effect=[status, dict(status, stage="DECISION")]))
    monkeypatch.setattr(review_memory.memory_pa, "collect", AsyncMock(return_value=[]))
    assert await review_memory.review(pool, "PA", RUN, "解释诊断") == []


def test_memory_never_leaks_into_next_turn_and_missing_scope_never_calls_provider(monkeypatch):
    app = FastAPI()
    app.include_router(chat.router)
    previous = dict(engine="openai", state="completed", question="旧问题", answer="禁止混入",
                    sources=[dict(tool="memory", run_id=str(uuid4()))])
    pool = SimpleNamespace(fetchrow=AsyncMock(return_value=None))
    store = SimpleNamespace(pool=AsyncMock(return_value=pool), begin=AsyncMock(), finish=AsyncMock(),
                            context=AsyncMock(return_value=([], "")), recall=AsyncMock(return_value=[]),
                            turns=AsyncMock(return_value=[dict(previous, question="600519行情",
                                sources=[dict(tool="market", instrument_id="600519")]), previous]))
    app.state.chat_history = store
    app.state.workflow_repository = object()
    monkeypatch.setattr(chat.chat_stream, "configuration", lambda: object())
    monkeypatch.setattr(review_memory.memory_a, "collect", AsyncMock(return_value=[fact("factor")]))
    calls = []

    async def stream(_, prompts):
        calls.append(str(prompts))
        yield "模拟回答"

    monkeypatch.setattr(chat.chat_stream, "stream", stream)
    headers = {"X-Chat-Browser": str(uuid4())}
    body = dict(question="开仓因子", thread_id=str(uuid4()), engine="openai", tool="memory", flow="A", run_id=str(RUN))
    with TestClient(app) as client:
        assert client.post("/v1/chat/ask", json=body, headers=headers).status_code == 404
        store.begin.assert_not_awaited()
        assert not calls
        pool.fetchrow.return_value = dict(cutoff=NOW, updated_at=NOW, state="RUNNING",
                                          stage="COMBINATION", reason=None)
        answer = client.post("/v1/chat/ask", json=body, headers=headers)
        events = [json.loads(line) for line in answer.iter_lines()]
        assert events[-1]["state"] == "completed"
        assert events[2]["source"]["run_id"] == str(RUN)
        assert events[3]["source"]["kind"] == "factor"
        assert "合成研究" in calls[0] and str(RUN) not in calls[0]
        store.context.assert_not_awaited()
        store.recall.assert_not_awaited()
        client.post("/v1/chat/ask", headers=headers,
                    json=dict(engine="openai", question="你好", thread_id=body["thread_id"]))
        assert len(calls) == 2 and "禁止混入" not in str(calls)
        assert "合成研究" not in calls[-1]
        assert "600519" not in calls[-1]
