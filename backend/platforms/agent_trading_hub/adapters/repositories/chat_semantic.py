"""Local handbook only. The application can SELECT through a dedicated reader."""
import asyncio
import json
import math

import asyncpg

from .. import local_bge as bge
from ...application import chat_knowledge as kb

ENDPOINT = dict(host="127.0.0.1", port=26548, database="chat_vectors",
                timeout=2, command_timeout=3, statement_cache_size=0)


def serialize(vector):
    if len(vector) != bge.DIMENSION or not math.isclose(math.hypot(*vector), 1, abs_tol=.001):
        raise ValueError("Invalid normalised vector")
    return json.dumps(vector, allow_nan=False, separators=(",", ":"))


def validate(rows):
    scores = [(row["chunk_id"], float(row["score"])) for row in rows]
    if (len(scores) != len(kb.TEXTS) or {k for k, _ in scores} != kb.TEXTS.keys()
            or any(not -1.000000000001 <= v <= 1.000000000001 for _, v in scores)):
        raise ValueError("Dense handbook release is incomplete or invalid")
    return [(k, min(v, 1.0)) for k, v in scores]


async def _fetch(conn, query):
    # Exact cosine scan is cheaper and deterministic on the 13-document release.
    async with conn.transaction(readonly=True):
        rows = await conn.fetch("""
            select chunk_id, 1 - (embedding <=> $3::text::vector) as score
            from public.handbook_vectors where revision=$1 and space=$2
            order by score desc, chunk_id
        """, kb.REVISION, bge.SPACE, query)
    return validate(rows)


async def retrieve(vector, password):
    query = serialize(vector)
    conn = await asyncpg.connect(**ENDPOINT, user="rag_reader", password=password,
                                 server_settings={"default_transaction_read_only": "on"})
    try:
        return await _fetch(conn, query)
    finally:
        await conn.close(timeout=1)


def _password():
    return json.loads(bge.READER.read_text(encoding="utf-8"))["password"]


async def nearest(question):
    return await retrieve(await bge.vector(question), _password())


class HandbookReader:
    """One lazy, bounded read pool per API lifespan. Never hold a connection during inference."""
    def __init__(self):
        self._pool = None
        self._lock = asyncio.Lock()

    async def nearest(self, question):
        query = serialize(await bge.vector(question))
        async with self._lock:
            if self._pool is None:
                self._pool = await asyncpg.create_pool(
                    **ENDPOINT, user="rag_reader", password=_password,
                    min_size=0, max_size=2, max_inactive_connection_lifetime=60,
                    server_settings={"default_transaction_read_only": "on"})
            pool = self._pool
        async with pool.acquire(timeout=2) as conn:
            return await _fetch(conn, query)

    async def close(self):
        async with self._lock:
            if self._pool is not None:
                pool, self._pool = self._pool, None
                try:
                    await asyncio.wait_for(pool.close(), timeout=4)
                except TimeoutError:
                    pool.terminate()
