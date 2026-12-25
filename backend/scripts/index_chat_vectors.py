"""Publish a versioned, public handbook to a dedicated local pgvector instance."""
import argparse
import asyncio
import json
import os
from tempfile import NamedTemporaryFile

import asyncpg

from platforms.agent_trading_hub.adapters import local_bge as bge
from platforms.agent_trading_hub.adapters.repositories import chat_semantic as semantic
from platforms.agent_trading_hub.application import chat_knowledge as kb


async def publish(conn, vectors):
    async with conn.transaction():
        if await conn.fetchval("select current_database()") != "chat_vectors":
            raise RuntimeError("Wrong vector database")
        if not await conn.fetchval("select extversion from pg_extension where extname='vector'"):
            raise RuntimeError("Install pgvector in the dedicated vector database")
        await conn.execute("""
            create table if not exists public.handbook_vectors(
                revision text not null, space text not null, chunk_id text not null,
                embedding vector(1024) not null, primary key(revision,space,chunk_id)
            );
            revoke all on public.handbook_vectors from public,rag_reader;
            grant select on public.handbook_vectors to rag_reader
        """)
        if await conn.fetchval("""select rolsuper or rolcreatedb or rolcreaterole
                  or has_table_privilege('rag_reader','public.handbook_vectors','INSERT, UPDATE, DELETE, TRUNCATE')
                  from pg_roles where rolname='rag_reader'"""):
            raise RuntimeError("Reader privileges are too broad")
        args = [(kb.REVISION, bge.SPACE, key, semantic.serialize(v)) for key, v in vectors.items()]
        await conn.executemany("""
            insert into public.handbook_vectors(revision,space,chunk_id,embedding)
            values($1,$2,$3,$4::text::vector) on conflict do nothing
        """, args)
        rows = await conn.fetch("""
            select v.chunk_id, 1 - (v.embedding <=> q.vec::vector) as score
            from public.handbook_vectors v
            left join unnest($3::text[], $4::text[]) q(id,vec) on v.chunk_id=q.id
            where v.revision=$1 and v.space=$2
        """, kb.REVISION, bge.SPACE, list(vectors), [a[3] for a in args])
        if any(score < .9999 for _, score in semantic.validate(rows)):
            raise RuntimeError("Published handbook does not match this encoder")


def activate(password):
    with NamedTemporaryFile("w", encoding="utf-8", dir=bge.READER.parent, delete=False) as handle:
        json.dump({"password": password}, handle)
    os.replace(handle.name, bge.READER)


async def main(enable=False):
    secret = json.loads((bge.READER.parent / "rag-maintenance.json").read_text(encoding="utf-8"))
    vectors = dict(zip(kb.TEXTS, bge.encode(list(kb.TEXTS.values())), strict=True))
    if not bge.rerank("成交 Tick", {"tick": kb.TEXTS["tick"]}):
        raise RuntimeError("Reranker unavailable")
    conn = await asyncpg.connect(**semantic.ENDPOINT, user="postgres", password=secret["password"])
    try:
        await publish(conn, vectors)
    finally:
        await conn.close()
    hits = await semantic.retrieve(vectors["tick"], secret["reader"])
    if hits[0][0] != "tick" or hits[0][1] < .9999:
        raise RuntimeError("Reader round-trip failed")
    if enable:
        activate(secret["reader"])
    print(json.dumps(dict(revision=kb.REVISION, space=bge.SPACE, documents=len(hits),
                          dimension=bge.DIMENSION, activated=enable)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--activate", action="store_true")
    asyncio.run(main(parser.parse_args().activate))
