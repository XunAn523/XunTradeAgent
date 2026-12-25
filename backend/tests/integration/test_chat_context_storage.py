"""Migrated, disposable PostgreSQL with an isolated Redis wire substitute."""
from uuid import uuid4

import pytest
from redis.exceptions import ConnectionError as RedisDisconnected

from platforms.agent_trading_hub.adapters.repositories.chat_history import ChatHistory
from platforms.shared.adapters.cache import RedisJsonCache


pytestmark = pytest.mark.integration


class CacheClient:
    def __init__(self):
        self.data = {}
        self.reads = []
        self.offline = False

    async def get(self, key):
        self.reads.append(key)
        if self.offline:
            raise RedisDisconnected()
        return self.data.get(key)

    async def set(self, key, value, px):
        if self.offline:
            raise RedisDisconnected()
        assert 0 < px <= 180_000
        self.data[key] = value

    async def aclose(self):
        pass


@pytest.fixture
async def chat(fresh_database_url, monkeypatch):
    cache = CacheClient()
    monkeypatch.setattr(RedisJsonCache, "configured", classmethod(
        lambda cls, namespace: cls("redis://unused", namespace, client=cache)))
    store = ChatHistory(fresh_database_url)
    try:
        yield store, cache, await store.pool()
    finally:
        await store.close()


async def say(store, owner, thread, question, *, new=False, review=False,
              sources=None, answer="模拟回答", state="completed", engine="openai"):
    identifier = uuid4()
    await store.begin(owner, thread, identifier, question, engine, new, review=review)
    await store.finish(identifier, answer, sources or [], state)
    return identifier


async def test_existing_long_thread_and_rolling_checkpoint(chat):
    store, cache, pool = chat
    owner, thread = uuid4(), uuid4()
    await pool.execute("insert into core.chat_threads(id,browser_id,title) values($1,$2,'旧会话')",
                       thread, owner)
    # The first eligible turn is outside the old UI's 100-row history window.
    await pool.execute("""
        insert into core.chat_turns(id,thread_id,question,answer,state,engine,created_at)
        select gen_random_uuid(), $1, '历史问题-' || i, '旧回答', 'completed', 'openai',
               now()-interval '1 day' + i * interval '1 second'
        from generate_series(1,120) i
    """, thread)
    await say(store, owner, thread, "不合规问题", answer="API_KEY=private-example")
    await say(store, owner, thread, "离线测试", engine="local")
    await say(store, owner, thread, "失败重试", state="failed")
    await say(store, owner, thread, "停止回答", state="stopped")
    assert len(await store.turns(owner, thread)) == 100
    recent, summary = await store.context(owner, thread)
    assert [t["question"] for t in recent] == [f"历史问题-{i}" for i in range(113, 121)]
    assert "历史问题-1\n" in summary and "历史问题-112" in summary
    assert "历史问题-106" not in summary and "旧回答" not in summary
    assert await pool.fetchval("select summary from core.chat_contexts where thread_id=$1", thread) == summary
    assert len(cache.data) == 1 and b"private-example" not in next(iter(cache.data.values()))
    await say(store, owner, thread, "新问题", sources=[
        {"tool": "recall", "summary": "不再授权"}, {"tool": "context", "summary": "旧摘要"}],
        answer="不再授权的跨会话回答")
    newer, rolled = await store.context(owner, thread)
    assert newer[-1]["answer"] == "" and newer[-1]["sources"] == []
    assert "历史问题-113" in rolled and "历史问题-107" not in rolled
    assert len(cache.data) == 2
    for i in range(8):
        await say(store, owner, thread, f"新追问-{i}")
    recent, summary = await store.context(owner, thread)
    assert "新问题" in summary and "历史问题-1\n" in summary
    assert "不再授权" not in summary and "旧摘要" not in summary
    assert not any("不再授权" in value.decode() for value in cache.data.values())


async def test_review_boundary_cuts_off_even_stopped_and_legacy_turns(chat):
    store, cache, pool = chat
    owner, thread = uuid4(), uuid4()
    await say(store, owner, thread, "最初问题", new=True)
    for i in range(9):
        await say(store, owner, thread, f"市场-{i}")
    assert (await store.context(owner, thread))[1]
    review = uuid4()
    await store.begin(owner, thread, review, "运行复盘", "openai", False, review=True)
    assert await store.context(owner, thread) == ([], "")
    assert not await pool.fetchval("select 1 from core.chat_contexts where thread_id=$1", thread)
    await store.finish(review, "", [], "stopped")
    assert await store.context(owner, thread) == ([], "")
    await say(store, owner, thread, "新目标")
    await say(store, owner, thread, "失败的复盘", review=True, state="failed")
    assert await store.context(owner, thread) == ([], "")
    await say(store, owner, thread, "旧客户端之前")
    await say(store, owner, thread, "旧客户端复盘", sources=[{"tool": "memory"}])
    assert await store.context(owner, thread) == ([], "")
    await say(store, owner, thread, "最后问题")
    recent, summary = await store.context(owner, thread)
    assert [t["question"] for t in recent] == ["最后问题"] and summary == ""
    assert not any("复盘" in value.decode() for value in cache.data.values())


async def test_cache_scope_pg_recheck_corruption_invalidation_and_outage(chat):
    store, cache, pool = chat
    owner, foreign, first, second = uuid4(), uuid4(), uuid4(), uuid4()
    earlier = await say(store, owner, first, "第一问题", new=True)
    await say(store, owner, first, "第二问题")
    expected = await store.context(owner, first)
    first_key = next(iter(cache.data))
    assert str(owner) not in first_key and str(first) not in first_key
    assert await store.context(owner, first) == expected
    assert cache.reads == [first_key]
    assert await store.context(foreign, first) == ([], "")
    assert cache.reads == [first_key]
    await say(store, owner, second, "另一个会话", new=True)
    await store.context(owner, second)
    second_key, = set(cache.data) - {first_key}
    cache.data[first_key] = cache.data[second_key]
    assert await store.context(owner, first) == expected
    cache.data[first_key] = b"not json"
    assert await store.context(owner, first) == expected
    cache.offline = True
    assert await store.context(owner, first) == expected
    await say(store, owner, first, "断连后")
    assert (await store.context(owner, first))[0][-1]["question"] == "断连后"
    cache.offline = False
    # A historical edit must invalidate even if the latest completed ID is unchanged.
    await store.context(owner, first)
    await pool.execute("delete from core.chat_turns where id=$1", earlier)
    recent, _ = await store.context(owner, first)
    assert [t["question"] for t in recent] == ["第二问题", "断连后"]
    await pool.execute("delete from core.chat_threads where id=$1", first)
    assert await store.context(owner, first) == ([], "")
    assert not await pool.fetchval("select 1 from core.chat_contexts where thread_id=$1", first)
