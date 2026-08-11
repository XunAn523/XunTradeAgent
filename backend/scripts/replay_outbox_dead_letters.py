"""Explicit, auditable replay for exhausted transactional-outbox deliveries."""

from __future__ import annotations

import argparse
import asyncio
import os


async def replay(*, database_url: str, limit: int, event_id: str | None) -> int:
    import asyncpg

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=1)
    try:
        async with pool.acquire() as connection:
            async with connection.transaction():
                clause = "and dead.event_id = $1::uuid" if event_id else ""
                args = (event_id, max(1, min(limit, 1000))) if event_id else (max(1, min(limit, 1000)),)
                limit_position = "$2" if event_id else "$1"
                rows = await connection.fetch(
                    f"""
                    select dead.event_id from core.outbox_dead_letters dead
                     where dead.replayed_at is null {clause}
                     order by dead.created_at
                     for update skip locked
                     limit {limit_position}
                    """,
                    *args,
                )
                for row in rows:
                    await connection.execute(
                        """
                        update core.outbox_events
                           set publish_status = 'PENDING', retry_count = 0, next_attempt_at = now(), lease_until = null
                         where event_id = $1::uuid and publish_status = 'DEAD'
                        """,
                        row["event_id"],
                    )
                    await connection.execute(
                        "update core.outbox_dead_letters set replayed_at = now() where event_id = $1::uuid",
                        row["event_id"],
                    )
                return len(rows)
    finally:
        await pool.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Move selected dead-letter outbox events back to PENDING")
    parser.add_argument("--event-id", help="replay one exact event UUID")
    parser.add_argument("--limit", type=int, default=100, help="maximum unreplayed dead letters")
    args = parser.parse_args()
    database_url = os.getenv(
        "DATABASE_URL", "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent"
    )
    print(f"replayed {asyncio.run(replay(database_url=database_url, limit=args.limit, event_id=args.event_id))} event(s)")


if __name__ == "__main__":
    main()
