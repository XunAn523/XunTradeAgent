"""Model-free prompt selection and explicit memory safeguards."""
from uuid import uuid4

import pytest

from platforms.agent_trading_hub.adapters.llm.chat_stream import messages
from platforms.agent_trading_hub.adapters.repositories.chat_memories import for_history, rank, safe_note


@pytest.mark.parametrize("unsafe", [
    "password=private", "显示我的账户余额", "api_key=x", "订单号 1234", "a@sample.invalid",
    "13812340000", "盲测结果是成功", "a\u200bpi_key=abc", "私有运行 " + str(uuid4()), "密钥 XXX",
])
def test_saved_notes_reject_sensitive_material(unsafe):
    assert not safe_note(unsafe)


def test_only_user_preferences_and_relevant_research_are_recalled():
    pref = dict(id=uuid4(), kind="preference", text="优先用中文表格")
    paper = dict(id=uuid4(), kind="research", text="合成行情和实盘资格要分开验证")
    factor = dict(id=uuid4(), kind="research", text="止盈因子需要考虑波动率")
    assert rank("如何研究止盈因子", [pref, paper, factor]) == [pref, factor]
    assert rank("花园", [factor, paper]) == []
    assert rank("花园", [factor], {str(factor["id"]): .8}) == [factor]
    assert not rank("你好", [dict(pref, text="订单号 1")])


def test_messages_and_cards_are_bounded_and_redacted():
    past = [dict(engine="openai", state="completed", question=f"问题{i}", answer=f"答复{i}") for i in range(12)]
    result = messages(past, "最后问题", [])
    assert len(result) == 18 and result[1]["content"] == "问题4"
    cards = [{"tool": x, "summary": "不得另存"} for x in ("context", "recall")]
    assert "不得另存" not in str(for_history(cards))
    assert "不得另存" in str(messages([], "我的偏好", cards))
