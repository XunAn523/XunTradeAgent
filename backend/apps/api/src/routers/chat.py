"""Interactive, read-only research chat. POST response is newline-delimited JSON."""
import asyncio
import json
from typing import Literal
from uuid import UUID, uuid4

import anyio
import asyncpg
from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from platforms.agent_trading_hub.adapters.llm import chat_stream
from platforms.agent_trading_hub.application.chat_queries import TOOLS, plan, query, resolve

router = APIRouter(prefix="/v1/chat", tags=["research-chat"])


class Question(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    thread_id: UUID | None = None
    question: str = Field(min_length=1, max_length=3000)
    symbol: str = Field(default="", max_length=32)
    tool: Literal["auto", "watchlist", "market", "ticks", "factors", "backtests"] = "auto"
    engine: Literal["local", "openai"] = "local"


class FolderName(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(min_length=1, max_length=48, pattern=r"^[^\x00-\x1f]+$")


class ThreadEdit(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    title: str | None = Field(default=None, min_length=1, max_length=120, pattern=r"^[^\x00-\x1f]+$")
    folder_id: UUID | None = None

    @model_validator(mode="after")
    def validate_fields(self):
        if not self.model_fields_set or ("title" in self.model_fields_set and self.title is None):
            raise ValueError("请填写会话标题或选择文件夹。")
        return self


def storage(request):
    store = request.app.state.chat_history
    if store is None:
        raise HTTPException(503, "问答历史需要 PostgreSQL。")
    return store


@router.get("/threads")
async def threads(request: Request, x_chat_browser: UUID = Header()):
    config = chat_stream.configuration()
    return {**await storage(request).sidebar(x_chat_browser), "model": config.model if config else None}


@router.post("/folders", status_code=201)
async def create_folder(payload: FolderName, request: Request, x_chat_browser: UUID = Header()):
    try:
        return await storage(request).create_folder(x_chat_browser, uuid4(), payload.name)
    except asyncpg.UniqueViolationError:
        raise HTTPException(409, "已有同名文件夹，请换一个名称。") from None


@router.patch("/folders/{folder_id}")
async def rename_folder(folder_id: UUID, payload: FolderName, request: Request, x_chat_browser: UUID = Header()):
    try:
        folder = await storage(request).rename_folder(x_chat_browser, folder_id, payload.name)
    except asyncpg.UniqueViolationError:
        raise HTTPException(409, "已有同名文件夹，请换一个名称。") from None
    if not folder:
        raise HTTPException(404, "未找到此文件夹。")
    return folder


@router.delete("/folders/{folder_id}")
async def delete_folder(folder_id: UUID, request: Request, x_chat_browser: UUID = Header()):
    if not await storage(request).delete_folder(x_chat_browser, folder_id):
        raise HTTPException(404, "未找到此文件夹。")
    return {"id": folder_id}


@router.patch("/threads/{thread_id}")
async def edit_thread(thread_id: UUID, payload: ThreadEdit, request: Request, x_chat_browser: UUID = Header()):
    try:
        row = await storage(request).update_thread(
            x_chat_browser, thread_id, title=payload.title,
            move="folder_id" in payload.model_fields_set, folder_id=payload.folder_id,
        )
    except asyncpg.ForeignKeyViolationError:
        raise HTTPException(404, "未找到目标文件夹。") from None
    if not row:
        raise HTTPException(404, "未找到此会话。")
    return row


@router.get("/threads/{thread_id}")
async def turns(thread_id: UUID, request: Request, x_chat_browser: UUID = Header()):
    rows = await storage(request).turns(x_chat_browser, thread_id)
    if not rows:
        raise HTTPException(404, "未找到此会话。")
    return {"items": rows}


def event(kind, **data):
    return json.dumps({"type": kind, **data}, ensure_ascii=False) + "\n"


async def local_reply(sources):
    if sources:
        text = "\n\n".join(f"[{i}] " + item["summary"].rstrip() for i, item in enumerate(sources, 1))
    else:
        text = ("当前使用本地只读查询。可以问我“600519 最近的成交 Tick”“我的自选有哪些”或“最近的回测”。"
                "要进行开放式多轮问答，请先配置兼容模型并在输入框下方切换。")
    for start in range(0, len(text), 16):
        yield text[start:start + 16]
        await asyncio.sleep(0.018)


@router.post("/ask")
async def ask(payload: Question, request: Request, x_chat_browser: UUID = Header()):
    store = storage(request)
    config = chat_stream.configuration() if payload.engine == "openai" else None
    if payload.engine == "openai" and not config:
        raise HTTPException(409, "请先填写本机 backend/.env.chat。")
    if chat_stream.PRIVATE.search(payload.question + " " + payload.symbol):
        raise HTTPException(422, "请移除凭据、账号和订单信息后再提问。")
    thread, turn = payload.thread_id or uuid4(), uuid4()
    past = await store.turns(x_chat_browser, thread) if payload.thread_id else []
    try:
        await store.begin(x_chat_browser, thread, turn, payload.question, payload.engine, not payload.thread_id)
    except LookupError:
        raise HTTPException(404, "未找到此会话。") from None
    except asyncpg.UniqueViolationError:
        raise HTTPException(409, "当前会话正在回答，请稍后重试。") from None

    async def events():
        sources, answer, status = [], "", "stopped"
        try:
            yield event("start", thread=str(thread), id=str(turn))
            async with asyncio.timeout(100):
                tools = plan(payload.question, payload.tool, past)
                target = None
                state = request.app.state
                if set(tools) & {"market", "ticks"}:
                    target = await resolve(store, payload.question, payload.symbol, past,
                                           await state.market_services.watchlist.list_items())
                for tool in tools:
                    label, path = TOOLS[tool]
                    yield event("tool", label=label)
                    try:
                        source = await query(tool, state, payload.question, target)
                    except Exception:
                        source = {"tool": tool, "path": path, "label": label, "source": label,
                                  "summary": f"{label}暂时无法读取，未使用替代数据。", "status": "failed"}
                    sources.append(source)
                    yield event("source", source=source)
                prompt = payload.question + ("\n指定标的 " + payload.symbol if payload.symbol else "")
                tokens = (chat_stream.stream(config, chat_stream.messages(past, prompt, sources))
                          if config else local_reply(sources))
                async for text in tokens:
                    if len(answer) + len(text) > 24000:
                        raise ValueError("Output bound exceeded")
                    answer += text
                    yield event("text", text=text)
                if not answer.strip():
                    raise ValueError("Empty model response")
                status = "completed"
        except Exception:
            status = "failed"
            answer += "\n回答未完成。请检查模型配置或数据服务，稍后再试。"
        finally:
            # A disconnected streaming client cancels the request task.
            with anyio.CancelScope(shield=True):
                await store.finish(turn, answer, sources, status)
        yield event("done", state=status, answer=answer)

    return StreamingResponse(events(), media_type="application/x-ndjson",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})
