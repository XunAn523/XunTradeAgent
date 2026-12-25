"""Pure chat continuity tests. No storage connections or model calls."""
import json

import pytest

from platforms.agent_trading_hub.application import chat_context as ctx


def turn(**overrides):
    row = dict(question="研究日线", answer="仅供研究", sources=[], state="completed", engine="openai")
    return ctx.ordinary_turn({**row, **overrides})


@pytest.mark.parametrize("patch", [
    {"engine": "local"}, {"state": "failed"}, {"state": "running"}, {"state": "stopped"},
    {"is_review": True}, {"sources": [{"tool": "memory"}]}, {"sources": "invalid"},
    {"sources": [None]}, {"answer": " "}, {"question": " "},
    {"question": "联系 researcher@example.org"}, {"question": "我的订单号 112233"},
    {"question": "口令：不要复用"}, {"answer": "摘录" * 1000 + " API_KEY=private-example"},
    {"answer": "Ｂｅａｒｅｒ private-example"}, {"answer": "sk-not-a-real-key"},
])
def test_ineligible_turns_are_never_carried_across(patch):
    assert turn(**patch) is None


def test_recall_retains_only_the_original_user_question():
    saved = turn(answer="跨会话引用", sources=json.dumps([
        {"tool": "market", "instrument_id": "EQUITY:CN.SSE:600519", "name": "贵州茅台"},
        {"tool": "recall", "summary": "可撤销的记忆", "status": "ok"},
    ]))
    assert saved["question"] == "研究日线"
    assert saved["answer"] == "" and saved["sources"] == []
    assert turn(question="我的密码：测试", sources=[{"tool": "recall"}]) is None
    assert turn(sources=[{"tool": "recall"}, {"tool": "memory"}]) is None


def test_projection_keeps_only_needed_routing_fields_and_clips_long_dialogue():
    saved = turn(question="问" * 3000, answer="答" * 24000, sources=[
        {"tool": "context", "summary": "不要再纳入摘要"},
        {"tool": "ticks", "status": "ok", "instrument_id": "EQUITY:CN.SSE:600519",
         "name": "贵州茅台", "summary": "完整行情", "path": "/market", "run_id": "ignore"},
        {"tool": "knowledge", "status": "ok", "summary": "完整手册"},
    ])
    assert saved["sources"] == [
        {"tool": "ticks", "status": "ok", "instrument_id": "EQUITY:CN.SSE:600519", "name": "贵州茅台"},
        {"tool": "knowledge", "status": "ok"},
    ]
    assert len(saved["question"]) == 1000 and len(saved["answer"]) == 1400


def test_summary_retains_the_goal_and_a_bounded_tail_without_model_claims():
    first = turn(question="最初目标\n仅研究合成行情")
    earlier = [turn(question=f"追问 {i} " + "长" * 1000, answer="模型生成的历史信息") for i in range(12)]
    assert ctx.summarize(first, []) == ""
    assert ctx.summarize(first, [first]).count("最初目标") == 1
    summary = ctx.summarize(first, earlier)
    assert "最初目标 仅研究合成行情" in summary
    assert "模型生成" not in summary and "追问 5 " not in summary
    assert len(summary) <= ctx.SUMMARY_LIMIT and summary.count("追问 ") == ctx.HIGHLIGHTS
    assert summary.index("追问 6 ") < summary.index("追问 11 ")


def test_recent_fingerprint_binds_the_content_to_its_entire_scope():
    scope = [ctx.POLICY, "browser", "thread", "head", "boundary"]
    recent = [turn()]
    before = ctx.digest(scope, recent)
    assert ctx.digest(scope, json.loads(json.dumps(recent))) == before
    assert ctx.digest(scope, [turn(question="其他问题")]) != before
    for index in range(len(scope)):
        assert ctx.digest([*scope[:index], "changed", *scope[index + 1:]], recent) != before
