"""Conversation storage isolated from analysis runs and all execution ledgers."""
import asyncio
import json
from uuid import UUID

import asyncpg

from platforms.agent_trading_hub.application import chat_context as context
from platforms.shared.adapters.cache import RedisJsonCache
from .chat_semantic import HandbookReader


_CACHE_TTL = 180
_CACHE_TIMEOUT = .2

# Resolve both the latest completed version and the last review (including a
# stopped or failed one) from PostgreSQL before consulting a disposable cache.
_HEAD = """
    select t.id, cut.created_at as boundary_at, cut.id as boundary_id, head.id as head_id,
           p.summary, p.recent_digest
    from core.chat_threads t
    left join lateral (
        select id,created_at from core.chat_turns
        where thread_id=t.id and (is_review or sources @> '[{"tool":"memory"}]'::jsonb)
        order by created_at desc,id desc limit 1
    ) cut on true
    left join lateral (
        select id from core.chat_turns
        where thread_id=t.id and state='completed' and engine='openai'
          and (created_at,id) > (coalesce(cut.created_at,'-infinity'::timestamptz),cut.id)
        order by created_at desc,id desc limit 1
    ) head on true
    left join core.chat_contexts p on p.thread_id=t.id and p.browser_id=t.browser_id
        and p.head_id=head.id and p.boundary_id is not distinct from cut.id and p.policy=$3
    where t.browser_id=$1 and t.id=$2
"""

_HISTORY = """
    select question,answer,sources,state,engine,is_review from core.chat_turns
    where thread_id=$1 and state='completed' and engine='openai'
      and (created_at,id) > (coalesce($2::timestamptz,'-infinity'::timestamptz),$3::uuid)
"""

_SAVE = """
    insert into core.chat_contexts(thread_id,browser_id,policy,head_id,boundary_id,summary,recent_digest)
    values($1,$2,$3,$4,$5,$6,$7)
    on conflict(thread_id) do update set browser_id=excluded.browser_id,policy=excluded.policy,
        head_id=excluded.head_id,boundary_id=excluded.boundary_id,summary=excluded.summary,
        recent_digest=excluded.recent_digest,refreshed_at=clock_timestamp()
"""


async def _load_context(conn, head):
    # Fetch only the recent tail and the first eligible question. A cursor can
    # skip any number of excluded turns without a fixed 100-message blind spot.
    args = head["id"], head["boundary_at"], head["boundary_id"]
    newest = []
    async for row in conn.cursor(_HISTORY + " order by created_at desc,id desc", *args, prefetch=16):
        turn = context.ordinary_turn(row)
        if turn:
            newest.append(turn)
            if len(newest) == context.RECENT + context.HIGHLIGHTS:
                break
    older = newest[context.RECENT:]
    summary = ""
    if older:
        first = older[-1]
        if len(older) == context.HIGHLIGHTS:
            async for row in conn.cursor(_HISTORY + " order by created_at,id", *args, prefetch=4):
                first = context.ordinary_turn(row)
                if first:
                    break
        summary = context.summarize(first, list(reversed(older)))
    return list(reversed(newest[:context.RECENT])), summary


class ChatHistory:
    def __init__(self, url: str):
        self.url = url
        self.handbook = HandbookReader()
        self._pool = None
        self._lock = asyncio.Lock()
        try:
            self._cache = RedisJsonCache.configured("chat-context")
            if self._cache is not None:
                self._cache.max_bytes = 128 * 1024
        except (KeyError, ValueError, ImportError):
            self._cache = None

    async def pool(self):
        async with self._lock:
            if self._pool is None:
                self._pool = await asyncpg.create_pool(self.url, min_size=1, max_size=5, command_timeout=8)
        return self._pool

    async def close(self):
        await self.handbook.close()
        if self._pool is not None:
            await self._pool.close()
        if self._cache is not None:
            await self._cache.close()

    async def sidebar(self, browser: UUID):
        # Read the complete title index and folder list from one snapshot.
        # Message bodies stay behind the per-thread history endpoint.
        async with (await self.pool()).acquire() as conn, conn.transaction(
            isolation="repeatable_read", readonly=True
        ):
            folders = await conn.fetch("""
                select id,name from core.chat_folders where browser_id=$1
                order by lower(name),id""", browser)
            threads = await conn.fetch("""
                select id,title,folder_id,updated_at from core.chat_threads where browser_id=$1
                order by updated_at desc,id""", browser)
        return {"items": [dict(row) for row in threads], "folders": [dict(row) for row in folders]}

    async def create_folder(self, browser: UUID, folder: UUID, name: str):
        return dict(await (await self.pool()).fetchrow("""
            insert into core.chat_folders(id,browser_id,name) values($1,$2,$3)
            returning id,name""", folder, browser, name))

    async def rename_folder(self, browser: UUID, folder: UUID, name: str):
        row = await (await self.pool()).fetchrow("""
            update core.chat_folders set name=$3 where browser_id=$1 and id=$2
            returning id,name""", browser, folder, name)
        return dict(row) if row else None

    async def delete_folder(self, browser: UUID, folder: UUID):
        return await (await self.pool()).fetchval("""
            delete from core.chat_folders where browser_id=$1 and id=$2 returning id""", browser, folder)

    async def update_thread(self, browser: UUID, thread: UUID, *, title: str | None,
                            move: bool, folder_id: UUID | None):
        # Omitted folder_id leaves the assignment intact. Explicit null unfiles it.
        row = await (await self.pool()).fetchrow("""
            update core.chat_threads set title=coalesce($3, title),
                folder_id=case when $4 then $5::uuid else folder_id end
            where browser_id=$1 and id=$2 returning id,title,folder_id,updated_at""",
            browser, thread, title, move, folder_id)
        return dict(row) if row else None

    async def turns(self, browser: UUID, thread: UUID):
        rows = await (await self.pool()).fetch("""
            select m.id,m.question,m.answer,m.sources,m.engine,m.created_at,
                case when m.state='running' and m.created_at < now()-interval '3 minutes'
                     then 'stopped' else m.state end as state
            from core.chat_turns m join core.chat_threads t on t.id=m.thread_id
            where t.browser_id=$1 and t.id=$2 order by m.created_at desc limit 100""", browser, thread)
        return [dict(row, sources=json.loads(row['sources'])) for row in reversed(rows)]

    async def context(self, browser: UUID, thread: UUID) -> tuple[list[dict], str]:
        """Return eight recent safe turns plus older questions from the current segment."""
        pool = await self.pool()
        async with pool.acquire() as conn, conn.transaction(isolation="repeatable_read"):
            head = await conn.fetchrow(_HEAD, browser, thread, context.POLICY)
            if not head or not head["head_id"]:
                return [], ""
            scope = [context.POLICY, str(browser), str(thread), str(head["head_id"]), str(head["boundary_id"])]
            if self._cache is not None and head["recent_digest"]:
                try:
                    async with asyncio.timeout(_CACHE_TIMEOUT):
                        recent = await self._cache.get(scope)
                    if isinstance(recent, list) and context.digest(scope, recent) == head["recent_digest"]:
                        return recent, head["summary"]
                except Exception:
                    # Redis is optional. Never reuse a failed or corrupt lookup.
                    pass
            recent, summary = await _load_context(conn, head)
            checksum = context.digest(scope, recent)
            if head["recent_digest"] != checksum or head["summary"] != summary:
                try:
                    # The savepoint makes a concurrent refresh or a read-only
                    # deployment harmless. No projection work runs in finish().
                    async with conn.transaction():
                        await conn.execute(_SAVE, thread, browser, context.POLICY, head["head_id"],
                                           head["boundary_id"], summary, checksum)
                except (asyncpg.PostgresError, TimeoutError):
                    return recent, summary
        if self._cache is not None and recent:
            try:
                async with asyncio.timeout(_CACHE_TIMEOUT):
                    await self._cache.set(scope, recent, _CACHE_TTL)
            except Exception:
                pass
        return recent, summary

    async def begin(self, browser, thread, turn, question, engine, new, review=False):
        async with (await self.pool()).acquire() as conn, conn.transaction():
            if new:
                await conn.execute("insert into core.chat_threads(id,browser_id,title) values($1,$2,$3)",
                                   thread, browser, ' '.join(question.split())[:48])
            else:
                exists = await conn.fetchval("""update core.chat_threads set updated_at=clock_timestamp()
                    where id=$1 and browser_id=$2 returning id""", thread, browser)
                if not exists:
                    raise LookupError
            await conn.execute("""update core.chat_turns set state='stopped'
                where thread_id=$1 and state='running' and created_at < now()-interval '3 minutes'""", thread)
            await conn.execute("""insert into core.chat_turns(id,thread_id,question,state,engine,is_review)
                values($1,$2,$3,'running',$4,$5)""", turn, thread, question, engine, review)

    async def finish(self, turn, answer, sources, state):
        await (await self.pool()).execute("""update core.chat_turns set answer=$2,sources=$3::jsonb,state=$4
            where id=$1 and state='running'""", turn, answer, json.dumps(sources, ensure_ascii=False), state)

    async def instrument(self, term):
        # Resolve already registered symbols only. A tool lookup never onboards data.
        rows = await (await self.pool()).fetch("""select instrument_id,display_name from public.instruments
            where upper(symbol)=upper($1) or display_name=$1 order by instrument_id limit 2""", term)
        if len(rows) == 1:
            return dict(rows[0])
        return None

    async def recall(self, browser, question):
        from platforms.agent_trading_hub.adapters.repositories import chat_memories
        return await chat_memories.recall(await self.pool(), browser, question)
