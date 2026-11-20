from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7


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
    lease_token: str
    lease_owner: str
    lease_until: datetime
    attempt: int
    stream_key: str | None = None
    publication_sequence: int | None = None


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
        if connection is not None and os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified' and event.event_type=='trading.order.changed.v1':
            from platforms.shared.adapters.analytics import AnalyticsStore
            await AnalyticsStore.enqueue_ref(connection,'order',str(event.payload['order_id']),{'event':event.to_dict()})
            if await connection.fetchval("select to_regclass('pa.reconciliations') is not null"):
                run_id=await connection.fetchval('''select i.execution_context->'pa_plan'->>'run_id' from trading.orders o
                    join trading.order_intents i using(order_intent_id) where o.order_id=$1::uuid''',str(event.payload['order_id']))
                if run_id:
                    from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
                    await DispatchRepository.enqueue_in(connection,'pa-workflow',run_id,'pa-reconcile:'+str(event.event_id),
                        {'request_id':run_id,'phase':'RECONCILIATION','cause_key':'order:'+str(event.payload['order_id'])+':'+str(event.payload['sequence'])})

    async def lease_batch(self, *, worker_id: str,limit: int = 100,lease_seconds: int = 30,max_retries: int=10) -> list[LeasedOutboxEvent]:
        self._limits(lease_seconds,max_retries)
        if not worker_id or len(worker_id)>120 or type(limit) is not int or not 1<=limit<=1000:
            raise ValueError("invalid outbox worker identity or batch bound")
        pool = await self._get_pool()
        token=new_uuid7()
        async with pool.acquire() as connection:
            async with connection.transaction():
                expired=await connection.fetch("""with expired as (
                    select event_id from core.outbox_events where tenant_id=$1::uuid and publish_status='LEASED'
                      and (lease_until is null or lease_until<=clock_timestamp()) order by lease_until nulls first for update skip locked limit $2)
                    update core.outbox_events e set retry_count=retry_count+1,
                        publish_status=case when retry_count+1 >= $3 then 'DEAD' else 'FAILED' end,
                        lease_token=null,lease_owner=null,lease_until=null,next_attempt_at=now(),last_failure_class='LEASE_EXPIRED'
                    from expired where e.event_id=expired.event_id returning e.event_id""",self._tenant_id,limit,max_retries)
                ids=[row["event_id"] for row in expired]
                if ids:
                    await connection.execute("""update core.outbox_delivery_attempts a set state='EXPIRED',completed_at=now(),failure_class='LEASE_EXPIRED'
                        from core.outbox_events e where a.event_id=e.event_id and a.attempt=e.lease_count
                        and a.state='LEASED' and e.event_id=any($1::uuid[])""",ids)
                    await self._dead_letters(connection,ids)
                rows = await connection.fetch(
                    """
                    with candidates as (
                        select e.event_id
                          from core.outbox_events e
                         where e.tenant_id=$3::uuid and e.publish_status in ('PENDING', 'FAILED')
                           and e.next_attempt_at <= clock_timestamp()
                           and (e.lease_until is null or e.lease_until <= clock_timestamp())
                           and (e.stream_key is null or not exists(select 1 from core.outbox_events prior
                               where prior.tenant_id=e.tenant_id and prior.event_type=e.event_type and prior.stream_key=e.stream_key
                               and prior.publication_sequence<e.publication_sequence and prior.publish_status<>'PUBLISHED'))
                         order by e.publication_sequence
                         for update of e skip locked
                         limit $1
                    )
                    update core.outbox_events event
                       set publish_status = 'LEASED',lease_until=clock_timestamp()+make_interval(secs=>$2::integer),
                           lease_token=$4::uuid,lease_owner=$5,lease_count=lease_count+1
                      from candidates
                     where event.event_id = candidates.event_id
                    returning event.event_id, event.event_type, event.schema_version,
                              event.correlation_id, event.causation_id, event.dedup_key, event.payload,
                              event.created_at,event.tenant_id,event.lease_token,event.lease_owner,event.lease_until,event.lease_count,
                              event.stream_key,event.publication_sequence
                    """,
                    limit,lease_seconds,self._tenant_id,token,worker_id,
                )
                if rows:
                    await connection.execute("""insert into core.outbox_delivery_attempts(event_id,attempt,lease_token,lease_owner,state,lease_until)
                        select event_id,lease_count,lease_token,lease_owner,'LEASED',lease_until from core.outbox_events
                        where event_id=any($1::uuid[]) and lease_token=$2::uuid""",[row["event_id"] for row in rows],token)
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
                lease_token=str(row["lease_token"]),lease_owner=row["lease_owner"],lease_until=row["lease_until"],attempt=row["lease_count"],
                stream_key=row['stream_key'],publication_sequence=row['publication_sequence'],
            )
            for row in rows
        ]

    async def mark_published(self,event_id: str,lease_token: str) -> bool:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                attempt=await connection.fetchval("""update core.outbox_events set publish_status='PUBLISHED',published_at=now(),
                    lease_until=null,lease_token=null,lease_owner=null,last_failure_class=null where event_id=$1::uuid
                    and tenant_id=$3::uuid and publish_status='LEASED' and lease_token=$2::uuid and lease_until>clock_timestamp()
                    returning lease_count""",event_id,lease_token,self._tenant_id)
                if attempt is None:
                    return False
                await connection.execute("""update core.outbox_delivery_attempts set state='PUBLISHED',completed_at=now()
                    where event_id=$1::uuid and attempt=$2 and lease_token=$3::uuid and state='LEASED'""",event_id,attempt,lease_token)
        return True

    async def mark_failed(
        self,
        event_id: str,
        lease_token: str,
        *,
        failure_class: str = "publish_error",
        retry_after_seconds: int = 5,
        max_retries: int = 10,
    ) -> bool:
        self._limits(30,max_retries)
        if type(retry_after_seconds) is not int or not 1<=retry_after_seconds<=300:
            raise ValueError("invalid outbox retry delay")
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                row = await connection.fetchrow(
                    """
                    update core.outbox_events
                       set publish_status = case when retry_count + 1 >= $3 then 'DEAD' else 'FAILED' end,
                           retry_count = retry_count + 1,
                           next_attempt_at = now() + make_interval(secs => least(300,$2::integer*power(2,least(retry_count,6)))),
                           lease_until=null,lease_token=null,lease_owner=null,last_failure_class=$6
                     where event_id=$1::uuid and tenant_id=$5::uuid and publish_status='LEASED'
                       and lease_token=$4::uuid and lease_until>clock_timestamp()
                 returning event_id,publish_status,lease_count
                    """,
                    event_id,
                    retry_after_seconds,max_retries,lease_token,self._tenant_id,failure_class[:120],
                )
                if row is None:
                    return False
                await connection.execute("""update core.outbox_delivery_attempts set state=$4,completed_at=now(),failure_class=$5
                    where event_id=$1::uuid and attempt=$2 and lease_token=$3::uuid and state='LEASED'""",
                    event_id,row["lease_count"],lease_token,row["publish_status"],failure_class[:120])
                await self._dead_letters(connection,[row["event_id"]])
        return True

    async def renew_batch(self,events:list[LeasedOutboxEvent],*,lease_seconds=30) -> set[str]:
        self._limits(lease_seconds,10)
        if not events:
            return set()
        pool=await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                rows=await connection.fetch("""update core.outbox_events e set lease_until=clock_timestamp()+make_interval(secs=>$3::integer)
                    from unnest($1::uuid[],$2::uuid[]) as owned(event_id,token)
                    where e.event_id=owned.event_id and e.lease_token=owned.token and e.tenant_id=$4::uuid
                      and e.publish_status='LEASED' and e.lease_until>clock_timestamp()
                    returning e.event_id,e.lease_count,e.lease_token,e.lease_until""",
                    [event.event_id for event in events],[event.lease_token for event in events],lease_seconds,self._tenant_id)
                if rows:
                    await connection.execute("""update core.outbox_delivery_attempts a set lease_until=e.lease_until
                        from core.outbox_events e where a.event_id=e.event_id and a.attempt=e.lease_count
                          and a.lease_token=e.lease_token and a.state='LEASED' and e.event_id=any($1::uuid[])""",
                        [row["event_id"] for row in rows])
        return {str(row["event_id"]) for row in rows}

    @staticmethod
    def _limits(lease_seconds,max_retries):
        if type(lease_seconds) is not int or not 1<=lease_seconds<=300 or type(max_retries) is not int or not 1<=max_retries<=100:
            raise ValueError("invalid outbox lease or retry bound")

    @staticmethod
    async def _dead_letters(connection,ids):
        await connection.execute("""insert into core.outbox_dead_letters(dead_letter_id,tenant_id,event_id,event_type,
            aggregate_type,aggregate_id,failure_class,retry_count,payload)
            select gen_random_uuid(),tenant_id,event_id,event_type,aggregate_type,aggregate_id,
                last_failure_class,retry_count,payload from core.outbox_events
            where event_id=any($1::uuid[]) and publish_status='DEAD'
            on conflict (event_id) do update set failure_class=excluded.failure_class,retry_count=excluded.retry_count,replayed_at=null""",ids)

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
