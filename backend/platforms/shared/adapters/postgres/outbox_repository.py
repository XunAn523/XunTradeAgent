from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from platforms.shared.kernel.events import EventEnvelope


LOCAL_TENANT_ID = "00000000-0000-0000-0000-000000000001"


@dataclass(frozen=True, slots=True)
class LeasedOutboxEvent:
    event_id: str
    event_type: str
    schema_version: int
    correlation_id: str | None
    causation_id: str | None
    dedup_key: str
    payload: dict[str, Any]
    occurred_at: datetime
    tenant_id: str


class PostgresOutboxRepository:
    """Outbox implementation that can participate in a caller's PG transaction."""

    def __init__(self, database_url: str, tenant_id: str = LOCAL_TENANT_ID) -> None:
        self._database_url = database_url
        self._tenant_id = tenant_id
        self._pool: Any | None = None
        self._guard = asyncio.Lock()

    async def append(
        self,
        event: EventEnvelope,
        *,
        aggregate_type: str,
        aggregate_id: str,
        connection: Any | None = None,
    ) -> None:
        executor = connection or await self._get_pool()
        tenant_id = event.tenant_id or self._tenant_id
        await executor.execute(
            """
            insert into core.outbox_events (
                event_id, tenant_id, aggregate_type, aggregate_id, event_type, schema_version,
                correlation_id, causation_id, dedup_key, payload
            ) values ($1::uuid, $2::uuid, $3, $4, $5, $6, $7::uuid, $8::uuid, $9, $10::jsonb)
            on conflict (tenant_id, aggregate_type, aggregate_id, event_type, dedup_key) do nothing
            """,
            event.event_id,
            tenant_id,
            aggregate_type,
            aggregate_id,
            event.event_type,
            event.schema_version,
            event.correlation_id,
            event.causation_id,
            event.dedup_key,
            json.dumps(dict(event.payload)),
        )

    async def lease_batch(self, *, limit: int = 100, lease_seconds: int = 30) -> list[LeasedOutboxEvent]:
        pool = await self._get_pool()
        lease_until = datetime.now(timezone.utc) + timedelta(seconds=max(1, lease_seconds))
        async with pool.acquire() as connection:
            async with connection.transaction():
                rows = await connection.fetch(
                    """
                    with candidates as (
                        select event_id
                          from core.outbox_events
                         where publish_status in ('PENDING', 'FAILED')
                           and next_attempt_at <= now()
                           and (lease_until is null or lease_until < now())
                         order by created_at
                         for update skip locked
                         limit $1
                    )
                    update core.outbox_events event
                       set publish_status = 'LEASED', lease_until = $2
                      from candidates
                     where event.event_id = candidates.event_id
                    returning event.event_id, event.event_type, event.schema_version,
                              event.correlation_id, event.causation_id, event.dedup_key, event.payload,
                              event.created_at, event.tenant_id
                    """,
                    max(1, min(limit, 1000)),
                    lease_until,
                )
        return [
            LeasedOutboxEvent(
                event_id=str(row["event_id"]),
                event_type=row["event_type"],
                schema_version=row["schema_version"],
                correlation_id=str(row["correlation_id"]) if row["correlation_id"] else None,
                causation_id=str(row["causation_id"]) if row["causation_id"] else None,
                dedup_key=row["dedup_key"],
                # asyncpg returns jsonb as a string unless a custom codec was
                # registered for that pool; accept both forms at this adapter
                # boundary so publishing is independent of pool setup.
                payload=(
                    dict(row["payload"])
                    if isinstance(row["payload"], dict)
                    else json.loads(row["payload"])
                ),
                occurred_at=row["created_at"],
                tenant_id=str(row["tenant_id"]),
            )
            for row in rows
        ]

    async def mark_published(self, event_id: str) -> None:
        pool = await self._get_pool()
        await pool.execute(
            """
            update core.outbox_events
               set publish_status = 'PUBLISHED', published_at = now(), lease_until = null
             where event_id = $1::uuid and publish_status = 'LEASED'
            """,
            event_id,
        )

    async def mark_failed(
        self,
        event_id: str,
        *,
        failure_class: str = "publish_error",
        retry_after_seconds: int = 5,
        max_retries: int = 10,
    ) -> None:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                row = await connection.fetchrow(
                    """
                    update core.outbox_events
                       set publish_status = case when retry_count + 1 >= $3 then 'DEAD' else 'FAILED' end,
                           retry_count = retry_count + 1,
                           next_attempt_at = now() + make_interval(secs => $2::integer), lease_until = null
                     where event_id = $1::uuid and publish_status = 'LEASED'
                 returning event_id, tenant_id, event_type, aggregate_type, aggregate_id, retry_count, payload,
                           publish_status
                    """,
                    event_id,
                    max(1, retry_after_seconds),
                    max(1, max_retries),
                )
                if row is not None and row["publish_status"] == "DEAD":
                    from platforms.shared.kernel.ids import new_uuid7

                    await connection.execute(
                        """
                        insert into core.outbox_dead_letters (
                            dead_letter_id, tenant_id, event_id, event_type, aggregate_type, aggregate_id,
                            failure_class, retry_count, payload
                        ) values ($1::uuid, $2::uuid, $3::uuid, $4, $5, $6, $7, $8, $9::jsonb)
                        on conflict (event_id) do nothing
                        """,
                        new_uuid7(), row["tenant_id"], row["event_id"], row["event_type"],
                        row["aggregate_type"], row["aggregate_id"], failure_class[:120], row["retry_count"],
                        json.dumps(
                            dict(row["payload"])
                            if isinstance(row["payload"], dict)
                            else json.loads(row["payload"])
                        ),
                    )

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._guard:
            if self._pool is None:
                import asyncpg

                self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=4)
        return self._pool
