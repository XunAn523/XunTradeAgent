"""Exercise the real prompt builder, transport double and a disposable PG store."""
import asyncio
import json
from uuid import UUID, uuid4

from fastapi import FastAPI
import asyncpg
import httpx
import pytest

from apps.api.src.routers import chat
from platforms.agent_trading_hub.adapters.repositories.chat_history import ChatHistory
from platforms.agent_trading_hub.adapters.repositories import chat_memories as notes


async def test_memory_consent_recall_forgetting_and_thread_boundary(fresh_database_url, monkeypatch):
    store = ChatHistory(fresh_database_url)
    app = FastAPI()
    app.include_router(chat.router)
    app.state.chat_history = store
    browser, other = uuid4(), uuid4()
    calls = []

    async def double(config, prompts):
        calls.append(str(prompts))
        yield "使用了蓝色表格" if "蓝色表格" in calls[-1] else "受控回答"

    monkeypatch.setattr(chat.chat_stream, "configuration", lambda: object())
    monkeypatch.setattr(chat.chat_stream, "stream", double)
    async def attach_version(request):
        if request.method != "GET" and "/memories" in request.url.path:
            owner = UUID(request.headers["X-Chat-Browser"])
            state = await notes.read(await store.pool(), owner)
            request.headers["If-Match"] = '"' + state["revision"] + '"'

    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test/v1/chat/",
                                     event_hooks={"request": [attach_version]},
                                     headers={"X-Chat-Browser": str(browser)}) as client:
            foreign = {"X-Chat-Browser": str(other)}
            path = "memories"

            async def ask(question, thread=None):
                r = await client.post("ask", json={"engine": "openai", "question": question, "thread_id": thread})
                assert r.status_code == 200
                events = [json.loads(line) for line in r.text.splitlines()]
                assert events[-1]["state"] == "completed"
                return events[0]["thread"], [e["source"] for e in events if e["type"] == "source"]

            info = (await client.get(path)).json()
            assert len(info["revision"]) == 64
            assert info == dict(recent_limit=8, summary=None, enabled=False, items=[], revision=info["revision"])
            assert (await client.post(path, json=dict(kind="research", text="订单号123"))).status_code == 422
            payload = dict(kind="preference", text="优先中文")
            r = await client.post(path, json=payload)
            assert r.status_code == 201
            item = path + "/" + r.json()["id"]
            assert (await client.post(path, json=payload)).status_code == 409
            assert (await client.get(path, headers=foreign)).json()["items"] == []
            assert (await client.patch(item, json=dict(text="x"), headers=foreign)).status_code == 404
            assert (await client.delete(item, headers=foreign)).status_code == 404
            assert (await client.patch(item, json=dict(text="首选蓝色表格"))).status_code == 200
            assert (await client.post(path, json=dict(kind="research", text="止盈因子要核查波动率"))).status_code == 201
            await ask("你好")
            assert "蓝色表格" not in calls[-1]
            assert (await client.put(path + "/settings", json={"enabled": True})).status_code == 200
            thread, cards = await ask("如何设计止盈因子")
            assert "蓝色表格" in calls[-1] and "波动率" in calls[-1]
            assert any(c["tool"] == "recall" for c in cards)
            assert "蓝色表格" not in str((await store.turns(browser, UUID(thread)))[0]["sources"])
            await ask("你好")
            assert "波动率" not in calls[-1] and "蓝色表格" in calls[-1]
            await client.put(path + "/settings", json={"enabled": False})
            await ask("你好", thread)
            assert "蓝色表格" not in calls[-1] and "波动率" not in calls[-1]
            await client.put(path + "/settings", json={"enabled": True})
            assert (await client.delete(item)).status_code == 200
            await ask("你好", thread)
            assert "蓝色表格" not in calls[-1]
            assert (await client.delete(path)).status_code == 200
            assert (await client.get(path)).json() == info

            thread, _ = await ask("最初研究目标")
            for i in range(8):
                await ask(f"问题第{i}项", thread)
            details = (await client.get(path, params=dict(thread_id=thread))).json()
            assert "最初研究目标" in details["summary"]
            assert not (await client.get(path, params=dict(thread_id=thread), headers=foreign)).json()["summary"]
            _, cards = await ask("继续解释", thread)
            assert "最初研究目标" in calls[-1] and any(s["tool"] == "context" for s in cards)
            await ask("另开一轮")
            assert "最初研究目标" not in calls[-1]
    finally:
        await store.close()


async def test_private_vectors_only_after_opt_in_and_within_one_browser(fresh_database_url, monkeypatch):
    owner, other = uuid4(), uuid4()
    calls = []
    unit = [1.0] + [0.0] * (notes.local_bge.DIMENSION - 1)
    text = "合成行情和实盘资格要分开验证"
    async with asyncpg.create_pool(fresh_database_url, min_size=1, max_size=1) as pool:
        async def vector(value):
            calls.append(value)
            # A single connection must be free even while the encoder is running.
            assert await asyncio.wait_for(pool.fetchval("select 1"), 1) == 1
            return unit

        monkeypatch.setattr(notes.local_bge, "vector", vector)
        item = await notes.save(pool, owner, "research", text)
        ident = item["id"]
        assert set(item) == {"id", "text", "kind", "updated_at"}
        assert not await notes.recall(pool, owner, "花园")
        await notes.configure(pool, other, True)
        pref = await notes.save(pool, other, "preference", "只用表格")
        assert not await notes.save(pool, other, None, "非法编辑", ident)
        assert text not in str(await notes.recall(pool, other, "花园"))
        assert not calls
        await notes.configure(pool, owner, True)
        assert calls == [text]
        sql = "select embedding,embedding_space from core.chat_saved_memories where id=$1"
        assert tuple(await pool.fetchrow(sql, ident)) == (unit, notes.local_bge.SPACE)
        assert tuple(await pool.fetchrow(sql, pref["id"])) == (None, None)
        cards = await notes.recall(pool, owner, "花园")
        assert text in cards[0]["summary"] and calls == [text, "花园"]
        assert notes.local_bge.SPACE not in str(cards) and "embedding" not in str(cards)
        assert (await notes.read(pool, owner))["items"] == [item]
        await pool.execute("update core.chat_saved_memories set embedding_space='old-v1' where id=$1", ident)
        assert not await notes.recall(pool, owner, "花园")
        assert calls == [text, "花园"]
        await notes.configure(pool, owner, False)
        await notes.save(pool, owner, None, "止盈因子要核查波动率", ident)
        assert tuple(await pool.fetchrow(sql, ident)) == (None, None)
        assert not await notes.recall(pool, owner, "止盈因子")
        assert calls == [text, "花园"]
        await notes.configure(pool, owner, True)
        assert calls[-1] == "止盈因子要核查波动率"
        await notes.save(pool, owner, None, "止损因子", ident)
        assert calls[-1] == "止损因子"
        assert tuple(await pool.fetchrow(sql, ident)) == (unit, notes.local_bge.SPACE)
        monkeypatch.setattr(notes.local_bge, "vector", unavailable)
        edited = await notes.save(pool, owner, None, "止盈因子要核查波动率", ident)
        assert tuple(await pool.fetchrow(sql, ident)) == (None, None)
        assert edited["text"] in str(await notes.recall(pool, owner, "如何研究止盈因子"))
        assert await notes.remove(pool, owner, ident)
        assert not await pool.fetchrow(sql, ident)


async def unavailable(_):
    raise OSError("controlled local model failure")


async def test_note_vector_revocation_edit_races_and_pg_contract(fresh_database_url, monkeypatch):
    owner = uuid4()
    unit = [1.0] + [0.0] * (notes.local_bge.DIMENSION - 1)
    async with asyncpg.create_pool(fresh_database_url, min_size=1, max_size=1) as pool:
        await notes.configure(pool, owner, True)
        monkeypatch.setattr(notes.local_bge, "vector", unavailable)
        row = await notes.save(pool, owner, "research", "初始方法")
        pref = await notes.save(pool, owner, "preference", "首选表格")
        ident = row["id"]
        update = "update core.chat_saved_memories set embedding=$2, embedding_space=$3 where id=$1"
        for record, value, space in (
            (pref["id"], unit, "v1"), (ident, unit, None), (ident, unit, ""),
            (ident, [1.0], "v1"), (ident, [0.0] * 1024, "v1"),
            (ident, [float("nan"), *unit[1:]], "v1"), (ident, [None, *unit[1:]], "v1"),
        ):
            with pytest.raises(asyncpg.CheckViolationError):
                await pool.execute(update, record, value, space)

        async def edit_while_encoding(_):
            await pool.execute("update core.chat_saved_memories set content='并发编辑' where id=$1", ident)
            return unit

        monkeypatch.setattr(notes.local_bge, "vector", edit_while_encoding)
        await notes.save(pool, owner, None, "修改前", ident)
        sql = "select content,embedding from core.chat_saved_memories where id=$1"
        assert tuple(await pool.fetchrow(sql, ident)) == ("并发编辑", None)
        await pool.execute(update, ident, unit, notes.local_bge.SPACE)
        await pool.execute("update core.chat_saved_memories set content='旧客户端编辑' where id=$1", ident)
        assert tuple(await pool.fetchrow(sql, ident)) == ("旧客户端编辑", None)

        async def revoke_while_encoding(_):
            await notes.configure(pool, owner, False)
            return unit

        monkeypatch.setattr(notes.local_bge, "vector", revoke_while_encoding)
        await notes.save(pool, owner, None, "关闭前", ident)
        assert tuple(await pool.fetchrow(sql, ident)) == ("关闭前", None)
        await pool.execute(update, ident, unit, notes.local_bge.SPACE)
        await notes.configure(pool, owner, True)
        assert await notes.recall(pool, owner, "花园") == []
        assert not (await notes.read(pool, owner))["enabled"]
        await notes.remove(pool, owner)
        assert not await pool.fetchrow(sql, ident)


async def test_two_tabs_cannot_overwrite_or_clear_unseen_items(fresh_database_url):
    store = ChatHistory(fresh_database_url)
    app = FastAPI()
    app.include_router(chat.router)
    app.state.chat_history = store
    owner = uuid4()
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test/v1/chat/",
                                     headers={"X-Chat-Browser": str(owner)}) as client:
            async def snapshot():
                data = (await client.get("memories")).raise_for_status().json()
                return data, {"If-Match": '"' + data["revision"] + '"'}

            _, empty = await snapshot()
            create = dict(kind="preference", text="简要回答")
            assert (await client.post("memories", json=create)).status_code == 428
            assert (await client.delete("memories", headers={"If-Match": "*"})).status_code == 412
            assert (await client.post("memories", headers=empty, json=create)).status_code == 201
            one, initial = await snapshot()
            item = "memories/" + one["items"][0]["id"]
            # Two requests start from exactly the same snapshot. Only one may win.
            results = await asyncio.gather(*(client.patch(item, headers=initial, json={"text": text})
                                             for text in ("使用中文", "使用英文")))
            assert sorted(r.status_code for r in results) == [200, 412]
            changed, current = await snapshot()
            assert changed["revision"] != one["revision"]
            assert (await client.delete(item, headers=initial)).status_code == 412
            assert (await client.put("memories/settings", headers=initial, json={"enabled": True})).status_code == 412
            assert (await client.post("memories", headers=current, json=create)).status_code == 201
            assert (await client.delete("memories", headers=current)).status_code == 412
            two, latest = await snapshot()
            assert len(two["items"]) == 2 and not two["enabled"]
            assert (await client.put("memories/settings", headers=latest, json={"enabled": True})).status_code == 200
            # A form opened with the switch OFF must not silently share new text.
            attempt = await client.post("memories", headers=latest, json=dict(create, text="未授权笔记"))
            assert attempt.status_code == 412 and "未授权笔记" not in attempt.text
            data, verified = await snapshot()
            assert len(data["items"]) == 2 and data["enabled"]
            assert (await client.delete("memories", headers=verified)).status_code == 200
            assert (await snapshot())[1] == empty
    finally:
        await store.close()


async def test_derived_index_failure_cannot_undo_committed_edits(fresh_database_url, monkeypatch):
    owner = uuid4()
    async with asyncpg.create_pool(fresh_database_url, min_size=1, max_size=1) as pool:
        async def faulty_refresh(*_):
            raise asyncpg.PostgresConnectionError("simulated outage")

        monkeypatch.setattr(notes, "_refresh", faulty_refresh)
        note = await notes.save(pool, owner, "research", "止盈因子和波动率")
        assert (await notes.configure(pool, owner, True))["enabled"]
        assert note["text"] in str(await notes.recall(pool, owner, "如何研究止盈因子"))

        async def stalled(*_):
            await asyncio.Event().wait()

        monkeypatch.setattr(notes, "_REFRESH_TIMEOUT", .03)
        monkeypatch.setattr(notes, "_refresh", stalled)
        edited = await asyncio.wait_for(notes.save(pool, owner, None, "止损因子", note["id"]), 2)
        assert (await notes.read(pool, owner))["items"] == [edited]
