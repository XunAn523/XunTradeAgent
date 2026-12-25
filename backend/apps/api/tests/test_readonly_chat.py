"""Offline OpenAI chat contract and information boundaries. Never use a live key."""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from pydantic import ValidationError
import pytest

from apps.api.src.routers import chat
from platforms.agent_trading_hub.adapters.llm import chat_stream
from platforms.agent_trading_hub.application.chat_context import ordinary_turn
from platforms.agent_trading_hub.application.chat_queries import guide_followup, plan, query, resolve


def test_whitelisted_tools_and_followup():
    assert plan("我的自选和回测", "auto", []) == ["watchlist", "backtests"]
    assert plan("最近的逐笔", "auto", []) == ["ticks"]
    assert plan("它呢", "auto", [{"sources": [{"tool": "market"}]}]) == ["market"]
    assert plan("帮我下单", "auto", []) == []
    with pytest.raises(ValidationError):
        chat.Question(question="query", tool="trading.submit_intent")


async def test_followup_does_not_reuse_unknown_symbol():
    store = SimpleNamespace(instrument=AsyncMock(return_value=None))
    previous = [{"sources": [{"instrument_id": "EQUITY:CN.SSE:600519", "name": "贵州茅台"}]}]
    assert (await resolve(store, "它的走势", "", previous, []))["display_name"] == "贵州茅台"
    assert await resolve(store, "999999 的走势", "", previous, []) is None


async def test_backtest_results_only_include_summary():
    repo = SimpleNamespace(
        list=AsyncMock(return_value={"total": 1, "items": [{"run_id": "123", "created_at": "2026-01-01T00:00:00Z",
                      "request": {"mode": "FACTOR", "account": "must-not-leak"}, "state": "SUCCEEDED"}]}),
        get=AsyncMock(return_value={"report": {"metrics": {"total_return": .15, "max_drawdown": -.03},
                                                   "trades": ["must-not-leak"]}}))
    result = await query("backtests", SimpleNamespace(backtest_repository=repo), "", None)
    assert "15.00%" in result["summary"] and "-3.00%" in result["summary"]
    assert "must-not-leak" not in str(result)


def test_model_configuration_and_limits(tmp_path, monkeypatch):
    for key in ["CHAT_BASE_URL", "CHAT_API_KEY", "CHAT_MODEL"]:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(chat_stream, "CONFIG", tmp_path / "chat.env")
    assert chat_stream.configuration() is None
    chat_stream.CONFIG.write_text("CHAT_BASE_URL=http://example.invalid/v1\nCHAT_MODEL=test\nCHAT_API_KEY=private", encoding="utf8")
    assert chat_stream.configuration() is None
    monkeypatch.setenv("CHAT_BASE_URL", "https://example.invalid/v1")
    config = chat_stream.configuration()
    assert config.url == "https://example.invalid/v1/chat/completions"
    assert config.model == "test" and "private" not in repr(config)
    past = [{"question": "private", "answer": "private", "state": "completed", "engine": "local"}]
    assert "private" not in str(chat_stream.messages(past, "hello", []))


def test_missing_engine_local_engine_and_missing_provider_never_create_turns(monkeypatch):
    app = FastAPI()
    app.include_router(chat.router)
    store = SimpleNamespace(begin=AsyncMock(), turns=AsyncMock())
    app.state.chat_history = store
    monkeypatch.setattr(chat_stream, "configuration", lambda: None)
    with TestClient(app) as client:
        for engine, status in [(None, 422), ("local", 422), ("openai", 409)]:
            body = {"question": "看一下我的自选"}
            if engine:
                body["engine"] = engine
            response = client.post("/v1/chat/ask", json=body, headers={"X-Chat-Browser": str(uuid4())})
            assert response.status_code == status
    store.begin.assert_not_awaited()
    store.turns.assert_not_awaited()


def test_compatible_stream_with_readonly_tool_and_no_network(monkeypatch):
    store = SimpleNamespace(begin=AsyncMock(), finish=AsyncMock(), turns=AsyncMock(return_value=[]),
                            recall=AsyncMock(return_value=[]))
    config = chat_stream.ChatConfig("https://test.invalid/v1/chat/completions", "offline", "test-credential")
    monkeypatch.setattr(chat_stream, "configuration", lambda: config)
    calls = []
    def provider(request):
        payload = json.loads(request.content)
        calls.append(payload)
        assert payload["stream"] and payload["model"] == "offline"
        assert "AAPL" in str(payload) and "must-not-leak" not in str(payload)
        assert "test-credential" not in str(payload)
        assert request.headers["authorization"] == "Bearer test-credential"
        return httpx.Response(200, text='data: {"choices":[{"delta":{"content":"你"}}]}\n\n'
                                      'data: {"choices":[{"delta":{"content":"好"}}]}\n\ndata: [DONE]\n\n')
    stream = chat_stream.stream
    monkeypatch.setattr(chat_stream, "stream", lambda cfg, messages: stream(cfg, messages, httpx.MockTransport(provider)))
    app = FastAPI()
    app.include_router(chat.router)
    app.state.chat_history = store
    watchlist = SimpleNamespace(list_items=AsyncMock(return_value=[
        {"symbol": "AAPL", "display_name": "Apple", "owner": "must-not-leak", "quote": None}]))
    app.state.market_services = SimpleNamespace(watchlist=watchlist)
    with TestClient(app) as client:
        headers = {"X-Chat-Browser": str(uuid4())}
        def send(question):
            return client.post("/v1/chat/ask", headers=headers, json={"question": question, "engine": "openai"})
        assert send("api_key=private").status_code == 422
        events = [json.loads(line) for line in send("显示我的自选").iter_lines()]
    assert len(calls) == 1
    assert [e['type'] for e in events] == ["start", "tool", "source", "text", "text", "done"]
    assert events[-1]['answer'] == "你好" and events[-1]['state'] == "completed"
    assert store.finish.await_args.args[-1] == "completed"


@pytest.mark.parametrize("tool, followup, expected", [
    ("market", "它的逐笔呢", "ticks"), ("ticks", "它的最新价呢", "market"),
    ("market", "继续", "market"), ("ticks", "继续", "ticks"),
    ("knowledge", "继续", "knowledge"),
])
async def test_preference_does_not_break_followup_or_reuse_an_earlier_asset(tool, followup, expected):
    previous = dict(question="先看 000001", answer="早先结果", state="completed", engine="openai",
                    sources=[dict(tool="market", status="ok", instrument_id="EQUITY:CN.SZSE:000001",
                                  name="平安银行")])
    public = dict(tool=tool, status="ok", summary="旧工具内容")
    if tool != "knowledge":
        public.update(instrument_id="EQUITY:CN.SSE:600519", name="贵州茅台")
    current = dict(question="如何做归因" if tool == "knowledge" else "查看 600519",
                   answer="之前引用的偏好", state="completed", engine="openai",
                   sources=[public, dict(tool="recall", summary="可撤销的偏好")])
    history = [ordinary_turn(previous), ordinary_turn(current)]
    assert plan(followup, "auto", history) == [expected]
    if tool == "knowledge":
        assert guide_followup(followup, history)
    else:
        target = await resolve(SimpleNamespace(instrument=AsyncMock(return_value=None)),
                               followup, "", history, [])
        assert target["instrument_id"] == "EQUITY:CN.SSE:600519"
    prompts = str(chat_stream.messages(history, followup, []))
    assert "偏好" not in str(history) and "旧工具内容" not in str(history)
    assert "之前引用的偏好" not in prompts and "可撤销的偏好" not in prompts


@pytest.mark.parametrize("question,symbol", [
    ("ＡＰＩ＿ＫＥＹ＝example", ""), ("委托号 EX123", ""), ("用户demo@example.invalid", ""),
    ("查报价", "a\u200bpi_key=example"), ("查报价", "账户编号 ABC"),
])
async def test_sensitive_inputs_rejected_before_any_access(monkeypatch, question, symbol):
    store = SimpleNamespace(begin=AsyncMock(), context=AsyncMock(), recall=AsyncMock())
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(chat_history=store)))
    monkeypatch.setattr(chat_stream, "configuration", lambda: pytest.fail("no model configuration needed"))
    payload = chat.Question(question=question, symbol=symbol, engine="openai")
    with pytest.raises(HTTPException) as exc:
        await chat.ask(payload, request, uuid4())
    assert exc.value.status_code == 422
    store.begin.assert_not_awaited()
    store.context.assert_not_awaited()
    store.recall.assert_not_awaited()
    with pytest.raises(ValueError, match="Sensitive"):
        chat_stream.messages([], question + "\n指定标的 " + symbol, [])


def test_prompt_redacts_before_json_encoding_and_preserves_other_citations():
    past = [dict(engine="openai", state="completed", question="旧问题", answer="敏感 委托号 EX123")]
    prompts = chat_stream.messages(past, "订单和账户如何隔离？", [
        dict(tool="knowledge", status="ok", summary="含有 ＡＰＩ＿ＫＥＹ＝example"),
        dict(tool="market", status="ok", summary="正常报价"),
    ])
    assert len(prompts) == 2 and "example" not in str(prompts) and "EX123" not in str(prompts)
    sources = json.loads(prompts[-1]["content"].split("\n只读数据摘要\n")[1])
    assert sources[0]["status"] == "failed" and sources[0]["index"] == 1
    assert sources[1]["summary"] == "正常报价" and sources[1]["index"] == 2


@pytest.mark.parametrize("reason", ["length", "content_filter", "tool_calls", "error", "stop"])
async def test_stream_finish_reason_controls_saved_state(monkeypatch, reason):
    store = SimpleNamespace(begin=AsyncMock(), finish=AsyncMock(), recall=AsyncMock(return_value=[]))
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(chat_history=store)))
    config = chat_stream.ChatConfig("https://test.invalid/v1/chat/completions", "offline", "fixture")
    monkeypatch.setattr(chat_stream, "configuration", lambda: config)
    original = chat_stream.stream

    def reply(_):
        packet = dict(choices=[dict(delta=dict(content="可见片段"), finish_reason=reason)])
        return httpx.Response(200, text="data: " + json.dumps(packet) + "\n\ndata: [DONE]\n\n")

    monkeypatch.setattr(chat_stream, "stream",
                        lambda cfg, messages: original(cfg, messages, httpx.MockTransport(reply)))
    payload = chat.Question(question="你好", engine="openai")
    response = await chat.ask(payload, request, uuid4())
    events = [json.loads(line) async for line in response.body_iterator]
    _, answer, sources, state = store.finish.await_args.args
    assert events[-1]["state"] == state == ("completed" if reason == "stop" else "failed")
    assert answer.startswith("可见片段") and events[-1]["answer"] == answer
    inherited = ordinary_turn(dict(engine="openai", state=state, question="你好",
                                   answer=answer, sources=sources))
    assert (inherited is not None) == (reason == "stop")
