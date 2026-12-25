"""Local handbook only. The application can SELECT through a dedicated reader."""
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
            or any(not -1.00001 <= v <= 1.00001 for _, v in scores)):
        raise ValueError("Dense handbook release is incomplete or invalid")
    return [(k, min(v, 1.0)) for k, v in scores]


async def retrieve(vector, password):
    # Exact cosine scan is cheaper and deterministic on the 13-document release.
    query = serialize(vector)
    conn = await asyncpg.connect(**ENDPOINT, user="rag_reader", password=password,
                                 server_settings={"default_transaction_read_only": "on"})
    try:
        async with conn.transaction(readonly=True):
            rows = await conn.fetch("""
                select chunk_id, 1 - (embedding <=> $3::text::vector) as score
                from public.handbook_vectors where revision=$1 and space=$2
                order by score desc, chunk_id
            """, kb.REVISION, bge.SPACE, query)
        return validate(rows)
    finally:
        await conn.close(timeout=1)


async def nearest(question):
    password = json.loads(bge.READER.read_text(encoding="utf-8"))["password"]
    return await retrieve(await bge.vector(question), password)
