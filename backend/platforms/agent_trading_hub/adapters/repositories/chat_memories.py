"""Only explicitly saved notes may leave a thread, and only after opt-in."""
from datetime import datetime, timezone
import re
import unicodedata
from uuid import uuid4

from platforms.agent_trading_hub.adapters.llm.chat_stream import PRIVATE
from platforms.agent_trading_hub.application import chat_knowledge as kb

MAX_ITEMS = 50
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


async def read(pool, browser):
    async with pool.acquire() as c, c.transaction(isolation="repeatable_read", readonly=True):
        enabled = await c.fetchval("select enabled from core.chat_memory_settings where browser_id=$1", browser)
        rows = await c.fetch(f"""select {_FIELDS} from core.chat_saved_memories where browser_id=$1
                                order by updated_at desc,id limit $2""", browser, MAX_ITEMS)
    return dict(enabled=bool(enabled), items=[dict(r) for r in rows])


async def configure(pool, browser, enabled):
    await pool.execute("""insert into core.chat_memory_settings(browser_id,enabled) values($1,$2)
        on conflict(browser_id) do update set enabled=excluded.enabled""", browser, enabled)
    return {"enabled": enabled}


async def save(pool, browser, kind, text, identifier=None):
    if not safe_note(text):
        raise ValueError("UNSAFE_NOTE")
    async with pool.acquire() as c, c.transaction():
        if identifier is not None:
            row = await c.fetchrow(f"""update core.chat_saved_memories
                set content=$3,updated_at=clock_timestamp() where id=$1 and browser_id=$2
                returning {_FIELDS}""", identifier, browser, text)
            return dict(row) if row else None
        await c.execute("""insert into core.chat_memory_settings(browser_id) values($1)
                           on conflict do nothing""", browser)
        await c.fetchval("select enabled from core.chat_memory_settings where browser_id=$1 for update", browser)
        if await c.fetchval("select count(*) from core.chat_saved_memories where browser_id=$1", browser) >= MAX_ITEMS:
            raise ValueError("NOTE_LIMIT")
        row = await c.fetchrow(f"""insert into core.chat_saved_memories(id,browser_id,kind,content)
            values($1,$2,$3,$4) returning {_FIELDS}""", uuid4(), browser, kind, text)
        return dict(row)


async def remove(pool, browser, identifier=None):
    if identifier is None:
        # Removing the parent revokes opt-in and atomically cascades to notes and vectors.
        await pool.execute("delete from core.chat_memory_settings where browser_id=$1", browser)
        return True
    return bool(await pool.fetchval("""delete from core.chat_saved_memories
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
    rows = await pool.fetch(f"""select {_FIELDS} from core.chat_saved_memories m
        join core.chat_memory_settings s using(browser_id)
        where m.browser_id=$1 and s.enabled order by updated_at desc,id limit $2""", browser, MAX_ITEMS)
    hits = rank(question, rows)
    if not hits:
        return []
    summaries = [("偏好" if r["kind"] == "preference" else "研究笔记") + " · " + r["text"] for r in hits]
    return [dict(tool="recall", status="ok", label="长期记忆", source="手动保存的偏好与研究笔记",
                 path="/chat", checked=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                 summary="\n".join(summaries))]


def for_history(sources):
    # Do not duplicate editable notes or derived summaries in immutable source cards.
    return [dict(s, summary="本轮使用了当时可见的记忆。当前内容请在记忆管理中核对。")
            if s["tool"] in {"recall", "context"} else s for s in sources]
