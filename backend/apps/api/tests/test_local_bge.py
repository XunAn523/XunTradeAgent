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


@pytest.mark.parametrize("bad", [OSError("private-secret"), TimeoutError(), {}, {"tick": .7}])
async def test_reranker_failure_keeps_valid_dense_evidence(monkeypatch, bad, caplog):
    monkeypatch.setattr(bge, "enabled", lambda: True)
    reader = AsyncMock()
    reader.nearest.return_value = [("pit", .81), ("tick", .8)]
    def failed(*_):
        if isinstance(bad, Exception):
            raise bad
        return bad
    monkeypatch.setattr(bge, "rerank", failed)
    q = "成交 Tick 和 F2 面板 PIT 有什么区别？"
    result = await index.rank(q, [], reader=reader)
    assert result == index.fuse(q, [], reader.nearest.return_value)
    assert len(result) == 2 and index.last_pipeline.get() == "rerank_fallback"
    assert "private-secret" not in caplog.text


async def test_no_dense_candidates_skip_inference_but_strict_mode_probes_it(monkeypatch):
    monkeypatch.setattr(bge, "enabled", lambda: True)
    reader = AsyncMock()
    reader.nearest.return_value = [("tick", .99)]
    for strict in (False, True):
        assert await index.rank("如何做意大利面", [], reader=reader, force_dense=strict) == []
        assert index.last_pipeline.get() == ("hybrid" if strict else "gated")
    reader.nearest.assert_awaited_once()


async def test_reader_pool_is_lazily_created_read_only_and_closed(monkeypatch):
    from unittest.mock import MagicMock
    conn, pool = MagicMock(), MagicMock()
    pool.acquire.return_value.__aenter__.return_value = conn
    pool.close = AsyncMock()
    conn.fetch = AsyncMock(return_value=[{"chunk_id": k, "score": .3} for k in kb.TEXTS])
    create = AsyncMock(return_value=pool)
    monkeypatch.setattr(semantic.asyncpg, "create_pool", create)
    monkeypatch.setattr(bge, "vector", AsyncMock(return_value=[1.] + [0.] * 1023))
    reader = semantic.HandbookReader()
    create.assert_not_awaited()
    for _ in range(2):
        assert len(await reader.nearest("成交 Tick")) == len(kb.TEXTS)
    create.assert_awaited_once()
    assert create.await_args.kwargs["user"] == "rag_reader"
    assert create.await_args.kwargs["server_settings"]["default_transaction_read_only"] == "on"
    assert conn.transaction.call_args.kwargs["readonly"] and conn.fetch.await_count == 2
    await reader.close()
    await reader.close()
    pool.close.assert_awaited_once()
