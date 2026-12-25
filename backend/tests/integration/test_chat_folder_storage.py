"""Verify the real PostgreSQL ownership constraints on an isolated database."""
from uuid import uuid4

import httpx
from fastapi import FastAPI

from apps.api.src.routers import chat
from platforms.agent_trading_hub.adapters.repositories.chat_history import ChatHistory


async def test_chat_folder_lifecycle_and_browser_isolation(fresh_database_url, monkeypatch):

    monkeypatch.setattr(chat.chat_stream, "configuration", lambda: None)
    store = ChatHistory(fresh_database_url)
    app = FastAPI()
    app.state.chat_history = store
    app.include_router(chat.router)
    browser, other, thread, turn = uuid4(), uuid4(), uuid4(), uuid4()
    owner = {"X-Chat-Browser": str(browser)}
    stranger = {"X-Chat-Browser": str(other)}
    pool = await store.pool()
    try:
        await store.begin(browser, thread, turn, "旧标题", "local", True)
        await store.finish(turn, "原回答", [], "completed")
        await pool.executemany("insert into core.chat_threads(id,browser_id,title) values($1,$2,$3)",
                               [(uuid4(), browser, f"test-{i}") for i in range(100)])
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                     base_url="http://test/v1/chat/", headers=owner) as client:
            path = f"threads/{thread}"
            before = (await client.get(path)).json()
            assert len((await client.get("threads")).json()["items"]) == 101
            folder = (await client.post("folders", json={"name": " Trade "})).json()
            assert folder["name"] == "Trade"
            fp = "folders/" + folder["id"]
            assert (await client.post("folders", json={"name": "trade"})).status_code == 409
            foreign = (await client.post("folders", headers=stranger, json={"name": "Trade"})).json()
            assert (await client.patch(fp, headers=stranger, json={"name": "x"})).status_code == 404
            assert (await client.delete(fp, headers=stranger)).status_code == 404
            assert (await client.patch(path, headers=stranger, json={"title": "x"})).status_code == 404
            assert (await client.get("threads", headers=stranger)).json()["items"] == []
            assert (await client.patch(fp, json={"name": "历史"})).json()["name"] == "历史"
            move = {"folder_id": folder["id"]}
            assert (await client.patch(path, json=move)).json()["title"] == "旧标题"
            renamed = (await client.patch(path, json={"title": "  交易研究 "})).json()
            assert renamed["title"] == "交易研究" and renamed["folder_id"] == folder["id"]
            assert (await client.patch(path, json={"title": "x", "folder_id": foreign["id"]})).status_code == 404
            assert (await client.patch(path, json={"folder_id": None})).json()["title"] == "交易研究"
            assert (await client.patch(path, json=move)).status_code == 200
            assert (await client.delete(fp)).status_code == 200
            listing = (await client.get("threads")).json()
            assert listing["folders"] == []
            row = next(x for x in listing["items"] if x["id"] == str(thread))
            assert row["title"] == "交易研究" and row["folder_id"] is None
            assert row["updated_at"] == renamed["updated_at"]
            assert (await client.get(path)).json() == before
    finally:
        await store.close()
