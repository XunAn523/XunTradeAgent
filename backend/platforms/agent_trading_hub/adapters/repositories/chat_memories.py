"""Only explicitly saved notes may leave a thread, and only after opt-in."""
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import hashlib
import json
import logging
import math
import re
import unicodedata
from uuid import uuid4

import asyncpg

from platforms.agent_trading_hub.adapters.llm.chat_stream import PRIVATE
from platforms.agent_trading_hub.application import chat_knowledge as kb
from .. import local_bge

MAX_ITEMS = 50
_VECTOR_TIMEOUT = 3
_REFRESH_TIMEOUT = 5
_log = logging.getLogger(__name__)
_FIELDS = "id,kind,content as text,updated_at"
# Reject identifying and financial details before they can enter the shared context.
_RESTRICTED = re.compile(
    r"密码|密钥|凭据|账户号?|账号|订单号?|委托号|持仓明细|可用余额|银行卡|身份证|留出结果|盲测结果|"
    r"\b(?:passw(?:or)?d|token|bearer|secret|authorization|api[_ -]?key|account[_ -]?id|order[_ -]?id)\b|"
    r"[\w.+-]+@[\w.-]+\.\w+|(?:\d[ -]?){11,}|https?://\S+|\b[a-f0-9]{32,}\b|"
    r"\b[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}\b", re.I | re.ASCII)


def safe_note(text):
    normalized = unicodedata.normalize("NFKC", text)
    return (bool(normalized.strip()) and len(normalized) <= 400
            and not any(unicodedata.category(ch).startswith("C") for ch in normalized)
            and not PRIVATE.search(normalized) and not _RESTRICTED.search(normalized))


def _unit(vector):
    return (isinstance(vector, list) and len(vector) == local_bge.DIMENSION
            and all(type(x) in (int, float) and -1.0001 <= x <= 1.0001 for x in vector)
            and abs(math.fsum(x * x for x in vector) - 1.0) <= .0001)


async def _encode(text):
    try:
        async with asyncio.timeout(_VECTOR_TIMEOUT):
            vector = await local_bge.vector(text)
        return vector if _unit(vector) else None
    except Exception:
        # Missing or unusable local model. Never send the text to a remote fallback.
        return None


async def _refresh(pool, browser, identifier):
    row = await pool.fetchrow("""
        select m.content,m.updated_at from core.chat_saved_memories m
        join core.chat_memory_settings s using(browser_id)
        where m.browser_id=$1 and s.enabled and m.id=$2 and m.kind='research'
          and m.embedding_space is distinct from $3""", browser, identifier, local_bge.SPACE)
    if not row or not safe_note(row["content"]):
        return
    # Inference may be slow. Neither a connection nor a row lock is held.
    vector = await _encode(row["content"])
    if vector is not None:
        # An intervening edit, deletion or revocation always wins.
        await pool.execute("""
            update core.chat_saved_memories m set embedding=$5::real[],embedding_space=$6
            from core.chat_memory_settings s
            where s.browser_id=m.browser_id and s.enabled and m.browser_id=$1 and m.id=$2
              and m.kind='research' and m.updated_at=$3 and m.content=$4""",
            browser, identifier, row["updated_at"], row["content"], vector, local_bge.SPACE)


async def _update_vectors(pool, browser, identifier=None):
    # Only derived data is written here. Never make a committed edit look
    # unsuccessful because the optional index timed out or lost its connection.
    try:
        async with asyncio.timeout(_REFRESH_TIMEOUT):
            if identifier is not None:
                await _refresh(pool, browser, identifier)
                return
            pending = await pool.fetch("""
                select id from core.chat_saved_memories where browser_id=$1 and kind='research'
                  and embedding_space is distinct from $2 order by updated_at desc,id limit $3""",
                browser, local_bge.SPACE, MAX_ITEMS)
            for row in pending:
                await _refresh(pool, browser, row["id"])
    except (TimeoutError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        _log.warning("Private note vectors deferred (%s)", type(exc).__name__)


class MemoryConflict(Exception):
    """The visible notes or the opt-in state have changed since the last read."""


async def _snapshot(c, browser):
    enabled = bool(await c.fetchval("select enabled from core.chat_memory_settings where browser_id=$1", browser))
    rows = await c.fetch(f"""select {_FIELDS} from core.chat_saved_memories where browser_id=$1
                            order by updated_at desc,id limit $2""", browser, MAX_ITEMS)
    # Only visible fields contribute. Refreshing an embedding, the active
    # thread or the conversation summary must not invalidate an open editor.
    visible = [str(browser), enabled, [list(row.values()) for row in rows]]
    digest = hashlib.sha256(json.dumps(visible, default=str, separators=(",", ":")).encode()).hexdigest()
    return dict(enabled=enabled, items=[dict(r) for r in rows], revision=digest)


async def read(pool, browser):
    async with pool.acquire() as c, c.transaction(isolation="repeatable_read", readonly=True):
        return await _snapshot(c, browser)


@asynccontextmanager
async def _mutation(pool, browser, expected):
    async with pool.acquire() as c, c.transaction():
        # Serialize writers for one browser even before the first note exists
        # or immediately after a clear. Read only after acquiring the lock.
        await c.execute("select pg_advisory_xact_lock(hashtextextended($1, 0))", "chat-memory:" + str(browser))
        if expected is not None and (await _snapshot(c, browser))["revision"] != expected:
            raise MemoryConflict()
        yield c


async def configure(pool, browser, enabled, *, expected=None):
    async with _mutation(pool, browser, expected) as c:
        await c.execute("""insert into core.chat_memory_settings(browser_id,enabled) values($1,$2)
            on conflict(browser_id) do update set enabled=excluded.enabled""", browser, enabled)
    if enabled:
        await _update_vectors(pool, browser)
    return {"enabled": enabled}


async def save(pool, browser, kind, text, identifier=None, *, expected=None):
    if not safe_note(text):
        raise ValueError("UNSAFE_NOTE")
    async with _mutation(pool, browser, expected) as c:
        if identifier is not None:
            row = await c.fetchrow(f"""update core.chat_saved_memories
                set content=$3,updated_at=clock_timestamp(),embedding=null,embedding_space=null
                where id=$1 and browser_id=$2
                returning {_FIELDS}""", identifier, browser, text)
        else:
            await c.execute("""insert into core.chat_memory_settings(browser_id) values($1)
                               on conflict do nothing""", browser)
            await c.fetchval("select enabled from core.chat_memory_settings where browser_id=$1 for update", browser)
            if await c.fetchval("select count(*) from core.chat_saved_memories where browser_id=$1", browser) >= MAX_ITEMS:
                raise ValueError("NOTE_LIMIT")
            row = await c.fetchrow(f"""insert into core.chat_saved_memories(id,browser_id,kind,content)
                values($1,$2,$3,$4) returning {_FIELDS}""", uuid4(), browser, kind, text)
    if row and row["kind"] == "research":
        await _update_vectors(pool, browser, row["id"])
    return dict(row) if row else None


async def remove(pool, browser, identifier=None, *, expected=None):
    async with _mutation(pool, browser, expected) as c:
        if identifier is None:
            # Removing the parent revokes opt-in and atomically cascades to notes and vectors.
            await c.execute("delete from core.chat_memory_settings where browser_id=$1", browser)
            return True
        return bool(await c.fetchval("""delete from core.chat_saved_memories
            where browser_id=$1 and id=$2 returning true""", browser, identifier))


def rank(question, items, dense=None):
    query = kb.embed(question, kb.IDF)
    preferences, research = [], []
    for item in items:
        if not safe_note(item["text"]):
            continue
        if item["kind"] == "preference":
            preferences.append(item)
        elif item["kind"] == "research":
            v = kb.embed(item["text"], kb.IDF)
            overlap = query.keys() & v.keys()
            score = sum(query[t] * v[t] for t in overlap)
            similarity = (dense or {}).get(str(item["id"]), 0)
            if ((score >= .16 and (len(overlap) >= 2 or any(t.startswith("@") for t in overlap)))
                    or similarity >= .72):
                research.append((score + max(0, similarity), item))
    research.sort(key=lambda pair: -pair[0])
    return preferences[:3] + [row for _, row in research[:2]]


async def recall(pool, browser, question):
    if not question.strip() or PRIVATE.search(unicodedata.normalize("NFKC", question)):
        return []
    available = await pool.fetchval("""
        select exists(select 1 from core.chat_saved_memories m
            join core.chat_memory_settings s using(browser_id)
            where m.browser_id=$1 and s.enabled and m.kind='research'
              and m.embedding_space=$2 and m.embedding is not null)""", browser, local_bge.SPACE)
    query = await _encode(question) if available else None
    # Re-read after inference. No revoked, deleted or superseded text is ranked.
    rows = await pool.fetch(f"""select {_FIELDS},
            case when m.kind='research' and m.embedding_space=$3 then m.embedding end as embedding
        from core.chat_saved_memories m
        join core.chat_memory_settings s using(browser_id)
        where m.browser_id=$1 and s.enabled order by updated_at desc,id limit $2""",
        browser, MAX_ITEMS, local_bge.SPACE if query is not None else None)
    dense, items = {}, []
    for row in rows:
        item = dict(row)
        vector = item.pop("embedding")
        items.append(item)
        if query is not None and _unit(vector):
            # Both sides are unit-normalized. Bound float32 rounding at the endpoints.
            similarity = math.fsum(x * y for x, y in zip(query, vector))
            dense[str(row["id"])] = max(-1.0, min(1.0, similarity))
    hits = rank(question, items, dense=dense)
    if not hits:
        return []
    summaries = [("偏好" if r["kind"] == "preference" else "研究笔记") + " · " + r["text"] for r in hits]
    return [dict(tool="recall", status="ok", label="长期记忆", source="手动保存的偏好与研究笔记",
                 path="/chat", checked=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                 summary="\n".join(summaries))]


def for_history(sources):
    # Do not duplicate editable notes or derived summaries in immutable source cards.
    return [dict(s, summary="本轮使用了当时可见的记忆。当前内容请在记忆管理中核对。")
            if s["tool"] in {"recall", "context"} and s.get("status") != "failed" else s for s in sources]
