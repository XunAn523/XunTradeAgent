"""Model-free prompt selection and explicit memory safeguards."""
from uuid import uuid4
from unittest.mock import AsyncMock

import pytest

from platforms.agent_trading_hub.adapters.llm.chat_stream import messages
from platforms.agent_trading_hub.adapters.repositories import chat_memories as notes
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


def test_dense_contract_accepts_only_finite_unit_vectors():
    size = notes.local_bge.DIMENSION
    assert notes._unit([1.0] + [0.0] * (size - 1))
    for vector in (None, [1.0], [0.0] * size, [1.0] * size, [[1.0]] * size):
        assert not notes._unit(vector)
    for x in (None, True, "1", float("inf"), float("nan"), 2.0):
        assert not notes._unit([x] + [0.0] * (size - 1))


async def test_model_failure_and_corrupt_vectors_preserve_sparse_recall(monkeypatch):
    pool = AsyncMock()
    pool.fetchval.return_value = True
    note = dict(id=uuid4(), kind="research", text="止盈因子需要考虑波动率")
    pool.fetch.return_value = [{**note, "embedding": [float("nan")] * notes.local_bge.DIMENSION}]
    unit = [1.0] + [0.0] * (notes.local_bge.DIMENSION - 1)
    encode = AsyncMock(side_effect=[OSError("unavailable"), None, [1.0], unit])
    monkeypatch.setattr(notes.local_bge, "vector", encode)
    for _ in range(3):
        cards = await notes.recall(pool, uuid4(), "如何研究止盈因子")
        assert note["text"] in cards[0]["summary"]
        assert "embedding" not in str(cards) and "unavailable" not in str(cards)
    assert await notes.recall(pool, uuid4(), "花园") == []
    assert await notes.recall(pool, uuid4(), "api_key=private") == []
    assert encode.await_count == 4


async def test_no_matching_private_space_skips_local_inference(monkeypatch):
    pool = AsyncMock()
    pool.fetchval.return_value = False
    pool.fetch.return_value = [dict(id=uuid4(), kind="preference", text="中文优先", embedding=None)]
    encode = AsyncMock()
    monkeypatch.setattr(notes.local_bge, "vector", encode)
    assert "中文优先" in str(await notes.recall(pool, uuid4(), "花园"))
    encode.assert_not_awaited()


async def test_private_encoder_timeout_and_cancellation(monkeypatch):
    import asyncio

    async def blocked(text):
        await asyncio.Event().wait()

    monkeypatch.setattr(notes, "_VECTOR_TIMEOUT", .02)
    monkeypatch.setattr(notes.local_bge, "vector", blocked)
    assert await asyncio.wait_for(notes._encode("花园"), 1) is None
    monkeypatch.setattr(notes.local_bge, "vector", AsyncMock(side_effect=asyncio.CancelledError))
    with pytest.raises(asyncio.CancelledError):
        await notes._encode("花园")
