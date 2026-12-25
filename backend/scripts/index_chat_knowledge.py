"""Publish the compiled, reviewed handbook. No file traversal, model calls or chat writes."""
import asyncio

import asyncpg

from platforms.agent_trading_hub.adapters.repositories.chat_knowledge import publish
from platforms.agent_trading_hub.application import chat_knowledge as kb
from platforms.shared.runtime.database import resolve_database_url


async def main():
    conn = await asyncpg.connect(resolve_database_url(), command_timeout=15)
    try:
        created = await publish(conn)
        print("published" if created else "verified", kb.SPACE, kb.REVISION,
              "chunks", len(kb.TEXTS), "dimensions", len(kb.IDF))
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
