"""Exercise retrieval and stream boundaries with no provider or credentials."""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from apps.api.src.routers import chat
from platforms.agent_trading_hub.adapters.llm import chat_stream
from platforms.agent_trading_hub.application import chat_knowledge as kb
from platforms.agent_trading_hub.application.chat_queries import plan


def test_routes_do_not_pull_private_results_for_handbook_questions():
    assert plan("成交 Tick 和报价 Tick 有什么区别？", "auto", []) == ["knowledge"]
    assert plan("如何做多因子合成？", "auto", []) == ["knowledge"]
    assert plan("我的最近回测怎么做归因", "auto", []) == ["backtests", "knowledge"]
    assert plan("600519 最近的成交 Tick", "auto", []) == ["ticks"]
    assert plan("我的自选", "knowledge", []) == ["knowledge"]
    assert plan("回测如何归因", "market", []) == ["market"]
    assert plan("如何解释 PA 的 NO_TRADE", "auto", []) == ["knowledge"]


def test_sparse_index_is_normalized_versioned_and_bounded():
    norms = {}
    for revision, key, term, weight in kb.vectors():
        assert revision == kb.REVISION and term and weight > 0
        norms[key] = norms.get(key, 0) + weight ** 2
    assert len(norms) == len(kb.HANDBOOK)
    assert all(abs(norm - 1) < 1e-9 for norm in norms.values())
    assert not kb.embed("", kb.IDF)
    assert kb.citations([("unknown", 0.9), ("tick", 0.01)])[0]["status"] == "empty"
    assert len(kb.citations([(s.key, 0.8) for s in kb.HANDBOOK])) == kb.TOP_K


@pytest.mark.parametrize("hits,expected", [
    ([("tick", .55)], "ok"), ([], "empty"), (RuntimeError("never-expose"), "failed"),
])
def test_model_receives_only_reviewed_sources_and_reports_gaps(monkeypatch, hits, expected):
    app = FastAPI()
    app.include_router(chat.router)
    legacy = dict(engine="local", state="completed", question="private-old-question",
                  answer="private-old-response", sources=[{"tool": "market"}])
    store = SimpleNamespace(pool=AsyncMock(return_value=object()), begin=AsyncMock(),
                            finish=AsyncMock(), turns=AsyncMock(return_value=[legacy]),
                            context=AsyncMock(return_value=([], "")), recall=AsyncMock(return_value=[]))
    app.state.chat_history = store
    calls = []
    search = AsyncMock(side_effect=hits if isinstance(hits, Exception) else None, return_value=hits)
    monkeypatch.setattr(chat, "search", search)
    monkeypatch.setattr(chat_stream, "configuration", lambda: object())

    async def stream(_, prompts):
        calls.append(prompts)
        yield "离线联调"

    monkeypatch.setattr(chat_stream, "stream", stream)
    body = {"engine": "openai", "thread_id": str(uuid4()), "question": "成交 Tick 和报价 Tick 有什么区别？"}
    with TestClient(app) as client:
        response = client.post("/v1/chat/ask", headers={"X-Chat-Browser": str(uuid4())}, json=body)
    events = [json.loads(line) for line in response.iter_lines()]
    assert [e["type"] for e in events] == ["start", "tool", "source", "text", "done"]
    item = events[2]["source"]
    assert item["status"] == expected and item["tool"] == "knowledge"
    assert "private-old" not in str(calls) and "never-expose" not in str(calls)
    assert len(calls) == 1 and item["summary"].splitlines()[0] in str(calls)
    assert store.finish.await_args.args[2] == [item]
    if expected == "ok":
        assert item["chunk_id"] == "tick" and item["revision"] == kb.REVISION
        assert "无法证明发生了成交" in str(calls)
        assert plan("继续", "auto", [{"sources": [item]}]) == ["knowledge"]
