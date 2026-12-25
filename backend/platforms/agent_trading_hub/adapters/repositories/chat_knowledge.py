"""PostgreSQL inverted vector index. Only the release command publishes vectors."""
import asyncio
from contextvars import ContextVar
import logging

from .. import local_bge
from . import chat_semantic
from platforms.agent_trading_hub.application import chat_knowledge as kb
from platforms.agent_trading_hub.application.hybrid_search import fuse

last_pipeline = ContextVar("handbook_pipeline", default="lexical")
_log = logging.getLogger(__name__)


async def publish(conn):
    rows = list(kb.vectors())
    async with conn.transaction():
        created = await conn.fetchval("""
            insert into core.chat_knowledge_releases(revision,space,chunk_count,dimension_count)
            values($1,$2,$3,$4) on conflict do nothing returning revision
        """, kb.REVISION, kb.SPACE, len(kb.TEXTS), len(kb.IDF))
        if created:
            await conn.copy_records_to_table("chat_knowledge_vectors", schema_name="core",
                                             columns=["revision", "chunk_id", "term", "weight"],
                                             records=rows)
        saved = await conn.fetch("""
            select revision,chunk_id,term,weight from core.chat_knowledge_vectors where revision=$1
        """, kb.REVISION)
        if sorted(map(tuple, saved)) != sorted(rows):
            raise RuntimeError("Knowledge release is incomplete or incompatible")
    return bool(created)


async def search(pool, question):
    last_pipeline.set("lexical")
    # For L2-normalized TF-IDF vectors the dot product equals cosine similarity.
    vector = kb.embed(question, kb.IDF)
    async with pool.acquire() as conn, conn.transaction(readonly=True):
        if not await conn.fetchval("""
            select 1 from core.chat_knowledge_releases
            where revision=$1 and space=$2 and chunk_count=$3 and dimension_count=$4
        """, kb.REVISION, kb.SPACE, len(kb.TEXTS), len(kb.IDF)):
            raise RuntimeError("Knowledge index not published for this release")
        rows = await conn.fetch("""
            select v.chunk_id, sum(q.weight * v.weight) as score
            from unnest($1::text[], $2::double precision[]) as q(term,weight)
            join core.chat_knowledge_vectors v on v.term=q.term and v.revision=$3
            group by v.chunk_id having sum(q.weight * v.weight) >= $4
              and (count(*) >= 2 or bool_or(v.term like '@%'))
            order by score desc, v.chunk_id limit $5
        """, list(vector), list(vector.values()), kb.REVISION, kb.MIN_SCORE, len(kb.SECTIONS))
    sparse = [(r["chunk_id"], r["score"]) for r in rows]
    return await rank(question, sparse)


async def rank(question, sparse):
    last_pipeline.set("lexical")
    if not local_bge.enabled() or not question.strip():
        return fuse(question, sparse)
    try:
        async with asyncio.timeout(12):
            dense = await chat_semantic.nearest(question)
            candidates = fuse(question, sparse, dense)
            last_pipeline.set("hybrid")
            if len(candidates) < 2:
                return candidates
            docs = {key: kb.TEXTS[key] for key, _ in candidates}
            scores = await asyncio.to_thread(local_bge.rerank, question, docs)
            last_pipeline.set("reranked")
            return fuse(question, sparse, dense, scores)
    except Exception as exc:
        # Do not log queries, DSNs, credentials or model tensors. Never fall
        # back to an external service. Cancellation still propagates.
        last_pipeline.set("degraded")
        _log.warning("Local semantic search unavailable (%s)", type(exc).__name__)
        return fuse(question, sparse)
