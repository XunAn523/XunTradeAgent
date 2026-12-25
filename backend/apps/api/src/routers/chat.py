"""Interactive, read-only research chat. POST response is newline-delimited JSON."""
import asyncio
from datetime import datetime, timezone
import json
from typing import Literal
from uuid import UUID, uuid4

import anyio
import asyncpg
from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from platforms.agent_trading_hub.adapters.llm import chat_stream
from platforms.agent_trading_hub.adapters.repositories import chat_memories
from platforms.agent_trading_hub.application.chat_context import RECENT, contains_private
from platforms.agent_trading_hub.adapters.repositories.chat_knowledge import last_pipeline, search
from platforms.agent_trading_hub.application.chat_knowledge import citations
from platforms.agent_trading_hub.application.chat_queries import TOOLS, guide_followup, plan, query, resolve
from apps.api.src.review_memory import review

router = APIRouter(prefix="/v1/chat", tags=["research-chat"])


class Question(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    thread_id: UUID | None = None
    question: str = Field(min_length=1, max_length=3000)
    symbol: str = Field(default="", max_length=32)
    tool: Literal["auto", "watchlist", "market", "ticks", "factors", "backtests", "knowledge", "memory"] = "auto"
    flow: Literal["A", "PA"] | None = None
    run_id: UUID | None = None
    # Old clients omitted the engine to request a free local response.
    # Require explicit intent before sending a question to any provider.
    engine: Literal["openai"]

    @model_validator(mode="after")
    def isolated_review(self):
        if self.tool == "memory":
            if self.flow is None or self.run_id is None or self.symbol:
                raise ValueError("复盘只允许选择一个流程与运行编号。")
        elif self.flow is not None or self.run_id is not None:
            raise ValueError("运行编号仅供运行复盘使用。")
        return self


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


class MemorySetting(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool


class MemoryText(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    text: str = Field(min_length=1, max_length=400)


class NewMemory(MemoryText):
    kind: Literal["preference", "research"]


@router.get("/memories")
async def memories(request: Request, x_chat_browser: UUID = Header(), thread_id: UUID | None = None):
    store = storage(request)
    result = await chat_memories.read(await store.pool(), x_chat_browser)
    summary = (await store.context(x_chat_browser, thread_id))[1] if thread_id else ""
    return dict(result, summary=summary or None, recent_limit=RECENT)


async def _modify_memory(request, browser, operation, *args):
    # A stale browser tab must not delete or overwrite changes it never saw.
    tag = request.headers.get("if-match")
    if not tag:
        raise HTTPException(428, "请刷新页面并读取最新记忆后再修改。")
    if len(tag) != 66 or tag[0] != '"' or tag[-1] != '"':
        raise HTTPException(412, "记忆版本无效，请重新读取。")
    try:
        return await operation(await storage(request).pool(), browser, *args, expected=tag[1:-1])
    except chat_memories.MemoryConflict:
        raise HTTPException(412, "记忆或开关已在其他页面更改，本次修改未提交。") from None


@router.put("/memories/settings")
async def memory_settings(payload: MemorySetting, request: Request, x_chat_browser: UUID = Header()):
    return await _modify_memory(request, x_chat_browser, chat_memories.configure, payload.enabled)


async def _write_note(request, browser, text, kind=None, identifier=None):
    try:
        row = await _modify_memory(request, browser, chat_memories.save, kind, text, identifier)
    except asyncpg.UniqueViolationError:
        raise HTTPException(409, "同类记忆中已有这段内容。") from None
    except ValueError as exc:
        if str(exc) == "NOTE_LIMIT":
            raise HTTPException(409, "最多保存 50 条记忆，请先整理旧内容。") from None
        raise HTTPException(422, "请只填写偏好或研究方法，移除凭据、个人信息、账户、订单和留出结果。") from None
    if not row:
        raise HTTPException(404, "未找到此记忆。")
    return row


@router.post("/memories", status_code=201)
async def create_memory(payload: NewMemory, request: Request, x_chat_browser: UUID = Header()):
    return await _write_note(request, x_chat_browser, payload.text, kind=payload.kind)


@router.patch("/memories/{identifier}")
async def edit_memory(identifier: UUID, payload: MemoryText, request: Request, x_chat_browser: UUID = Header()):
    return await _write_note(request, x_chat_browser, payload.text, identifier=identifier)


@router.delete("/memories/{identifier}")
async def forget(identifier: UUID, request: Request, x_chat_browser: UUID = Header()):
    if not await _modify_memory(request, x_chat_browser, chat_memories.remove, identifier):
        raise HTTPException(404, "未找到此记忆。")
    return {"id": identifier}


@router.delete("/memories")
async def clear_memories(request: Request, x_chat_browser: UUID = Header()):
    await _modify_memory(request, x_chat_browser, chat_memories.remove)
    return {"enabled": False}


@router.post("/ask")
async def ask(payload: Question, request: Request, x_chat_browser: UUID = Header()):
    prompt = payload.question + ("\n指定标的 " + payload.symbol if payload.symbol else "")
    if contains_private(prompt):
        raise HTTPException(422, "请移除凭据、联系方式、账号和订单标识后再提问。")
    store = storage(request)
    config = chat_stream.configuration()
    if not config:
        raise HTTPException(409, "请先填写本机 backend/.env.chat。")
    thread, turn = payload.thread_id or uuid4(), uuid4()
    if payload.tool == "memory":
        enabled = "workflow_repository" if payload.flow == "A" else "pa_inputs"
        if getattr(request.app.state, enabled, None) is None:
            raise HTTPException(409, "此流程未启用。")
        try:
            selected = await review(await store.pool(), payload.flow, payload.run_id, payload.question)
        except (asyncpg.PostgresError, TimeoutError):
            raise HTTPException(503, "复盘证据暂不可读，未调用模型。") from None
        if not selected:
            raise HTTPException(404, "未找到可见的运行证据或状态已变化，未调用模型。")
    try:
        await store.begin(x_chat_browser, thread, turn, payload.question, payload.engine, not payload.thread_id,
                          review=payload.tool == "memory")
    except LookupError:
        raise HTTPException(404, "未找到此会话。") from None
    except asyncpg.UniqueViolationError:
        raise HTTPException(409, "当前会话正在回答，请稍后重试。") from None

    async def events():
        sources, answer, status = [], "", "stopped"
        try:
            yield event("start", thread=str(thread), id=str(turn))
            async with asyncio.timeout(100):
                # The thread is now reserved and ownership has been established.
                past, summary = [], ""
                if payload.thread_id and payload.tool != "memory":
                    past, summary = await store.context(x_chat_browser, thread)
                tools = plan(payload.question, payload.tool, past, payload.symbol)
                target = None
                state = request.app.state
                if set(tools) & {"market", "ticks"}:
                    target = await resolve(store, payload.question, payload.symbol, past,
                                           await state.market_services.watchlist.list_items())
                for tool in tools:
                    if tool == "memory":
                        yield event("tool", label="运行复盘")
                        sources.extend(selected)
                        for item in selected:
                            yield event("source", source=item)
                        continue
                    if tool == "knowledge":
                        yield event("tool", label="知识库")
                        question = past[-1]["question"] if guide_followup(payload.question, past) else payload.question
                        try:
                            evidence = citations(await search(await store.pool(), question,
                                                              reader=getattr(store, "handbook", None)))
                            pipeline = last_pipeline.get()
                            title = {"hybrid": "混合检索", "reranked": "混合精排",
                                     "rerank_fallback": "精排回退", "gated": "词项筛选",
                                     "degraded": "词项回退", "lexical": "词项检索"}[pipeline]
                            for citation in evidence:
                                citation.update(pipeline=pipeline, label=f"知识库 · {title}")
                        except Exception:
                            evidence = [{"tool": "knowledge", "label": "知识库", "path": "/workflows",
                                         "source": "研究手册", "status": "failed",
                                         "summary": "知识索引不可用，无法核实项目规则。请明确说明这一限制。"}]
                        sources.extend(evidence)
                        for item in evidence:
                            yield event("source", source=item)
                        continue
                    label, path = TOOLS[tool]
                    yield event("tool", label=label)
                    try:
                        source = await query(tool, state, payload.question, target)
                    except Exception:
                        source = {"tool": tool, "path": path, "label": label, "source": label,
                                  "summary": f"{label}暂时无法读取，未使用替代数据。", "status": "failed"}
                    sources.append(source)
                    yield event("source", source=source)
                if payload.tool != "memory":
                    additional = []
                    if summary:
                        additional.append(dict(tool="context", label="会话摘要", source="当前会话 · 较早提问",
                            path="/chat", checked=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                            status="ok", summary=summary))
                    try:
                        async with asyncio.timeout(5):
                            additional.extend(await store.recall(x_chat_browser, payload.question))
                    except (TimeoutError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
                        additional.append(dict(tool="recall", label="长期记忆", source="本次未使用长期记忆",
                            path="/chat", checked=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                            status="failed", summary="长期记忆暂不可用，仅依据其余已核实的信息回答。"))
                    for item in additional:
                        sources.append(item)
                        yield event("source", source=item)
                tokens = chat_stream.stream(config, chat_stream.messages(past, prompt, sources))
                async for text in tokens:
                    if len(answer) + len(text) > 24000:
                        raise ValueError("Output bound exceeded")
                    answer += text
                    yield event("text", text=text)
                if not answer.strip():
                    raise ValueError("Empty model response")
                status = "completed"
        except chat_stream.IncompleteResponse:
            status = "failed"
            answer += "\n模型提前停止，回答不完整。本轮内容不会用于后续追问。"
        except Exception:
            status = "failed"
            answer += "\n回答未完成。请检查模型配置或数据服务，稍后再试。"
        finally:
            # A disconnected streaming client cancels the request task.
            with anyio.CancelScope(shield=True):
                await store.finish(turn, answer, chat_memories.for_history(sources), status)
        yield event("done", state=status, answer=answer)

    return StreamingResponse(events(), media_type="application/x-ndjson",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})
