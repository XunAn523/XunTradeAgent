"""Exercise the real prompt builder, transport double and a disposable PG store."""
import json
from uuid import UUID, uuid4

from fastapi import FastAPI
import httpx

from apps.api.src.routers import chat
from platforms.agent_trading_hub.adapters.repositories.chat_history import ChatHistory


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
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test/v1/chat/",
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
            assert info == dict(recent_limit=8, summary=None, enabled=False, items=[])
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
