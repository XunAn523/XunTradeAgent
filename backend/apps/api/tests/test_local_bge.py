"""No inference packages, model downloads or remote services required."""
import asyncio
from hashlib import sha256
from unittest.mock import AsyncMock

import pytest

from platforms.agent_trading_hub.adapters import local_bge as bge
from platforms.agent_trading_hub.adapters.repositories import chat_knowledge as index, chat_semantic as semantic
from platforms.agent_trading_hub.application import chat_knowledge as kb


def test_checksum_and_opt_in(tmp_path, monkeypatch):
    local = tmp_path / "test"
    monkeypatch.setattr(bge, "READER", local)
    monkeypatch.setenv("CHAT_RAG_MODE", "hybrid")
    assert not bge.enabled()
    local.write_bytes(b"weights")
    bge.verify(local, sha256(b"weights").hexdigest())
    with pytest.raises(ValueError):
        bge.verify(local, "0" * 64)
    assert bge.enabled()
    monkeypatch.setenv("CHAT_RAG_MODE", "lexical")
    assert not bge.enabled()
    monkeypatch.delenv("CHAT_RAG_MODE")
    monkeypatch.setenv("XUNTRADE_LOAD_LOCAL_CONFIG", "0")
    assert not bge.enabled()


@pytest.mark.parametrize("vector", [[1], [0.] * 1024, [float("nan")] * 1024, [1.] * 1024])
def test_reject_malformed_queries_before_database(vector):
    with pytest.raises(ValueError):
        semantic.serialize(vector)


def test_only_exact_versioned_release_members_can_rank():
    rows = [{"chunk_id": key, "score": .6} for key in kb.TEXTS]
    assert len(semantic.validate(rows)) == len(rows)
    for bad in (rows[1:], rows + rows[:1], rows[:-1] + [dict(rows[-1], chunk_id="injected")],
                rows[:-1] + [dict(rows[-1], score=float("nan"))]):
        with pytest.raises(ValueError):
            semantic.validate(bad)


@pytest.mark.parametrize("error", [TimeoutError, OSError, ValueError])
async def test_offline_fallback_does_not_echo_query_or_password(monkeypatch, caplog, error):
    monkeypatch.setattr(bge, "enabled", lambda: True)
    monkeypatch.setattr(semantic, "nearest", AsyncMock(side_effect=error("private-secret")))
    assert await index.rank("成交 Tick secret-query", [("tick", .45)]) == [("tick", .45)]
    assert index.last_pipeline.get() == "degraded"
    assert "private-secret" not in caplog.text and "secret-query" not in caplog.text


async def test_rerank_is_bounded_and_cancellation_is_not_swallowed(monkeypatch):
    monkeypatch.setattr(bge, "enabled", lambda: True)
    monkeypatch.setattr(semantic, "nearest", AsyncMock(return_value=[("pit", .9), ("injected", .89)]))
    def rerank(question, docs):
        assert set(docs) == {"tick", "pit"}
        return {"tick": .9, "pit": .1}
    monkeypatch.setattr(bge, "rerank", rerank)
    hits = await index.rank("成交 Tick 和 F2 面板 PIT 有什么区别", [("tick", .6), ("pit", .7)])
    assert index.last_pipeline.get() == "reranked"
    assert hits == [("tick", .6), ("pit", .7)]
    monkeypatch.setattr(semantic, "nearest", AsyncMock(side_effect=asyncio.CancelledError))
    with pytest.raises(asyncio.CancelledError):
        await index.rank("成交 Tick", [("tick", .6)])


async def test_disabled_never_touches_onnx_or_vector_database(monkeypatch):
    monkeypatch.setattr(bge, "enabled", lambda: False)
    nearest = AsyncMock()
    monkeypatch.setattr(semantic, "nearest", nearest)
    assert await bge.vector("a") is None
    assert await index.rank("成交 Tick", [("tick", .5)]) == [("tick", .5)]
    nearest.assert_not_awaited()
    assert index.last_pipeline.get() == "lexical"
