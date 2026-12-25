"""Conversation storage isolated from analysis runs and all execution ledgers."""
import asyncio
import json
from uuid import UUID

import asyncpg


class ChatHistory:
    def __init__(self, url: str):
        self.url = url
        self._pool = None
        self._lock = asyncio.Lock()

    async def pool(self):
        async with self._lock:
            if self._pool is None:
                self._pool = await asyncpg.create_pool(self.url, min_size=1, max_size=5, command_timeout=8)
        return self._pool

    async def close(self):
        if self._pool is not None:
            await self._pool.close()

    async def threads(self, browser: UUID):
        return [dict(row) for row in await (await self.pool()).fetch("""
            select id,title,updated_at from core.chat_threads where browser_id=$1
            order by updated_at desc limit 100""", browser)]

    async def turns(self, browser: UUID, thread: UUID):
        rows = await (await self.pool()).fetch("""
            select m.id,m.question,m.answer,m.sources,m.engine,m.created_at,
                case when m.state='running' and m.created_at < now()-interval '3 minutes'
                     then 'stopped' else m.state end as state
            from core.chat_turns m join core.chat_threads t on t.id=m.thread_id
            where t.browser_id=$1 and t.id=$2 order by m.created_at desc limit 100""", browser, thread)
        return [dict(row, sources=json.loads(row['sources'])) for row in reversed(rows)]

    async def begin(self, browser, thread, turn, question, engine, new):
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
            await conn.execute("""insert into core.chat_turns(id,thread_id,question,state,engine)
                values($1,$2,$3,'running',$4)""", turn, thread, question, engine)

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
