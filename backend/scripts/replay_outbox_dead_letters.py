"""Explicit, auditable replay for exhausted transactional-outbox deliveries."""

from __future__ import annotations

import argparse
import asyncio
import json
from uuid import UUID

from platforms.shared.runtime.database import resolve_database_url
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7


async def replay(*, database_url: str, limit: int, event_id: str | None,tenant_id: str=LOCAL_TENANT_ID,
                 reason: str="manual recovery") -> int:
    if not reason.strip() or len(reason)>500:
        raise ValueError("replay requires a reason of 1 to 500 characters")
    import asyncpg

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=1)
    try:
        async with pool.acquire() as connection:
            async with connection.transaction():
                rows = await connection.fetch(
                    """
                    select e.event_id,e.retry_count,e.lease_count from core.outbox_events e
                    join core.outbox_dead_letters dead using(event_id)
                     where dead.replayed_at is null and e.publish_status='DEAD'
                       and e.tenant_id=$1::uuid and dead.tenant_id=$1::uuid and ($2::uuid is null or e.event_id=$2::uuid)
                     order by dead.created_at,e.event_id for update of e skip locked limit $3
                    """,
                    tenant_id,event_id,max(1,min(limit,1000)),
                )
                for row in rows:
                    await connection.execute(
                        """
                        update core.outbox_events
                           set publish_status='PENDING',retry_count=0,next_attempt_at=now(),lease_until=null,
                               lease_token=null,lease_owner=null,last_failure_class=null
                         where event_id = $1::uuid and publish_status = 'DEAD'
                        """,
                        row["event_id"],
                    )
                    await connection.execute(
                        "update core.outbox_dead_letters set replayed_at = now() where event_id = $1::uuid",
                        row["event_id"],
                    )
                    await connection.execute("""insert into core.audit_events(audit_id,tenant_id,aggregate_type,
                        aggregate_id,event_type,correlation_id,payload)
                        values ($1::uuid,$2::uuid,'outbox_event',$3,'outbox.delivery.replayed.v1',$4::uuid,$5::jsonb)""",
                        new_uuid7(),tenant_id,str(row["event_id"]),row["event_id"],json.dumps({"reason":reason,
                            "previous_retry_count":row["retry_count"],"previous_lease_count":row["lease_count"]}))
                return len(rows)
    finally:
        await pool.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Move selected dead-letter outbox events back to PENDING")
    parser.add_argument("--event-id", help="replay one exact event UUID")
    parser.add_argument("--limit", type=int, default=100, help="maximum unreplayed dead letters")
    parser.add_argument("--tenant-id",type=UUID,default=UUID(LOCAL_TENANT_ID))
    parser.add_argument("--reason",default="manual recovery",help="audit reason for this replay")
    args = parser.parse_args()
    database_url = resolve_database_url()
    count=asyncio.run(replay(database_url=database_url,limit=args.limit,event_id=args.event_id,tenant_id=str(args.tenant_id),reason=args.reason))
    print(f"replayed {count} event(s)")


if __name__ == "__main__":
    main()
