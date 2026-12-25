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


def test_recall_retains_question_and_public_routing_but_never_the_answer_or_raw_notes():
    saved = turn(answer="跨会话引用", sources=json.dumps([
        {"tool": "market", "status": "ok", "instrument_id": "EQUITY:CN.SSE:600519",
         "name": "贵州茅台", "summary": "原始行情", "run_id": "private"},
        {"tool": "watchlist", "summary": "不沿用自选"},
        {"tool": "recall", "summary": "可撤销的记忆", "status": "ok"},
    ]))
    assert saved["question"] == "研究日线"
    assert saved["answer"] == ""
    assert saved["sources"] == [{"tool": "market", "status": "ok",
                                 "instrument_id": "EQUITY:CN.SSE:600519", "name": "贵州茅台"}]
    assert turn(question="我的密码：测试", sources=[{"tool": "recall"}]) is None
    assert turn(sources=[{"tool": "recall"}, {"tool": "memory"}]) is None


@pytest.mark.parametrize("text", [
    "账户和订单如何隔离？", "模拟账户为什么需要对账？", "订单是如何撮合的？",
    "帮我比较 600519 000001 的行情", "委托有哪些状态？", "账户余额怎么核对？",
])
def test_general_account_and_order_topics_are_not_identifiers(text):
    assert not ctx.contains_private(text)
    assert turn(question=text) is not None


@pytest.mark.parametrize("text", [
    "ＡＰＩ＿ＫＥＹ＝example", "A\u200bPI_KEY=example", "用户demo@example.invalid",
    "电话 138-1234-0000", "订单编号：AC9", "账户ID a", "委托号 ABC", "账户：ABC123",
    "授权 Bearer TEST", "账户号 012345", "order_id=X", "密\u200b码=example",
])
def test_identifiers_and_disguised_credentials_do_not_survive_history(text):
    assert ctx.contains_private(text)
    assert turn(question=text) is None
    assert turn(answer=text) is None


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
