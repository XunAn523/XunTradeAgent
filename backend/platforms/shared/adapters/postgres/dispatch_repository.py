"""PG business ownership and transactional Outbox; Kafka alone dispatches execution."""
import asyncio
import hashlib
import json

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID,PostgresOutboxRepository
from platforms.shared.kernel.dispatch import CONTRACTS
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7


def decoded(value): return json.loads(value) if isinstance(value,str) else value


class DispatchRepository:
    def __init__(self,database_url):
        self.database_url=database_url
        self._pool=None
        self._guard=asyncio.Lock()

    async def pool(self):
        if self._pool is None:
            async with self._guard:
                if self._pool is None:
                    import asyncpg
                    self._pool=await asyncpg.create_pool(self.database_url,min_size=1,max_size=4,timeout=5,command_timeout=10)
        return self._pool

    @staticmethod
    async def enqueue_in(connection,kind,aggregate_id,key,payload,*,public_window=None):
        contract=CONTRACTS[kind]
        raw=json.dumps(payload,sort_keys=True,separators=(',',':'),allow_nan=False)
        if len(raw.encode())>contract.max_bytes:raise ValueError('Dispatch payload exceeds its contract budget')
        digest=hashlib.sha256(raw.encode()).hexdigest()
        if public_window is not None:
            # Serialize only identical public refreshes. No row lock on the
            # worker's lease, and no resetting retry/backoff on a page reload.
            scope = f'public-refresh:v1:{LOCAL_TENANT_ID}:{kind}:{digest}'
            await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))', scope)
            active = await connection.fetchval("""
                select dispatch_id from core.dispatch_tasks
                where tenant_id=$1::uuid and kind=$2 and request_hash=$3 and aggregate_id=$4
                  and idempotency_key like 'public-refresh:v1:%'
                  and state in ('PENDING','RUNNING','WAITING')
                limit 1""", LOCAL_TENANT_ID, kind, digest, str(aggregate_id))
            if active:
                return str(active)
            key = f'public-refresh:v1:{digest}:{public_window}'
        await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','dispatch:'+kind+':'+key)
        existing=await connection.fetchrow('select dispatch_id,request_hash from core.dispatch_tasks where tenant_id=$1::uuid and kind=$2 and idempotency_key=$3',LOCAL_TENANT_ID,kind,key)
        if existing is not None:
            if existing['request_hash']!=digest:raise ValueError('Dispatch idempotency identity has different content')
            return str(existing['dispatch_id'])
        identifier=new_uuid7()
        await connection.execute('''insert into core.dispatch_tasks(dispatch_id,tenant_id,kind,aggregate_id,idempotency_key,request_hash,payload,next_delivery_at)
            values($1::uuid,$2::uuid,$3,$4,$5,$6,$7::jsonb,now()+interval '30 seconds')''',identifier,LOCAL_TENANT_ID,kind,str(aggregate_id),key,digest,raw)
        await DispatchRepository.publish_in(connection,identifier,kind,str(aggregate_id),0)
        return identifier

    @staticmethod
    async def publish_in(connection,identifier,kind,aggregate_id,generation,*,dead=False):
        contract=CONTRACTS[kind]
        topic=contract.dead_letter_topic if dead else contract.topic if generation==0 else contract.retry_topic
        event=EventEnvelope.create(topic,{'dispatch_id':identifier,'generation':generation,'partition_key':LOCAL_TENANT_ID+':'+aggregate_id},
            dedup_key=identifier+':'+str(generation)+(':dead' if dead else ''),tenant_id=LOCAL_TENANT_ID)
        await PostgresOutboxRepository('').append(event,aggregate_type='dispatch',aggregate_id=aggregate_id,connection=connection)

    async def enqueue(self,kind,aggregate_id,key,payload):
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():return await self.enqueue_in(connection,kind,aggregate_id,key,payload)

    async def enqueue_public_refresh(self, kind, aggregate_id, payload, window):
        if (kind not in {'market-interactive', 'market-detail', 'market-background'}
                or payload.get('kind') not in {'bars', 'trade-tape', 'order-book', 'watchlist-quotes'}
                or payload.get('key') != aggregate_id or aggregate_id.startswith('sample:')
                or type(window) is not int or window < 0):
            raise ValueError('Expected an automatic public market refresh')
        # The marker keeps explicit requests out of the refresh payload hash.
        # Redrives inherit the payload but use a distinct idempotency namespace.
        async with (await self.pool()).acquire() as connection, connection.transaction():
            return await self.enqueue_in(connection, kind, aggregate_id, None,
                                         {**payload, 'public_refresh': True}, public_window=window)

    async def get(self,identifier):
        row=await (await self.pool()).fetchrow('select * from core.dispatch_tasks where tenant_id=$1::uuid and dispatch_id=$2::uuid',LOCAL_TENANT_ID,identifier)
        return {**dict(row),'payload':decoded(row['payload'])} if row else None

    async def claim(self,identifier,kind,worker,*,generation=0,seconds=30):
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                row=await connection.fetchrow('''select * from core.dispatch_tasks where tenant_id=$1::uuid and dispatch_id=$2::uuid
                    and kind=$3 for update''',LOCAL_TENANT_ID,identifier,kind)
                if row is None:raise ValueError('Kafka dispatch scope is unknown')
                if row['state'] in {'SUCCEEDED','DEAD'}:return None
                if generation!=row['generation']:return None
                if await connection.fetchval('select $1>clock_timestamp()',row['eligible_at']):return None
                if row['lease_until'] is not None and await connection.fetchval('select $1>clock_timestamp()',row['lease_until']):return None
                token=new_uuid7()
                grant=await connection.fetchrow('''update core.dispatch_tasks set state='RUNNING',lease_token=$2::uuid,lease_owner=$3,
                    lease_until=clock_timestamp()+make_interval(secs=>$4),next_delivery_at=clock_timestamp()+make_interval(secs=>$4),
                    delivery_count=delivery_count+1 where dispatch_id=$1::uuid returning *,
                    (clock_timestamp()-created_at>=interval '1 hour') as collection_expired''',identifier,token,worker,seconds)
                return {**dict(grant),'payload':decoded(grant['payload'])}

    async def renew(self,identifier,token,*,seconds=30):
        return bool(await (await self.pool()).fetchval('''update core.dispatch_tasks set lease_until=clock_timestamp()+make_interval(secs=>$3),
            next_delivery_at=clock_timestamp()+make_interval(secs=>$3) where dispatch_id=$1::uuid and lease_token=$2::uuid
            and state='RUNNING' and lease_until>clock_timestamp() returning true''',identifier,token,seconds))

    @staticmethod
    async def fence(connection,identifier,token):
        row=await connection.fetchrow('''select dispatch_id from core.dispatch_tasks where dispatch_id=$1::uuid and lease_token=$2::uuid
            and state='RUNNING' and lease_until>clock_timestamp() for update''',identifier,token)
        if row is None:raise RuntimeError('Dispatch execution ownership expired')

    async def finish(self,identifier,token,*,completed,error=None,detail=None):
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                await self.fence(connection,identifier,token)
                row=await connection.fetchrow('select * from core.dispatch_tasks where dispatch_id=$1::uuid',identifier)
                from platforms.shared.kernel.collection_failures import retry_delay
                collection=row['kind'].startswith('market-')
                deferred=bool(collection and detail and detail.get('deferred'))
                failures=row['failure_count']+int(error is not None and not deferred)
                expired=collection and await connection.fetchval("select clock_timestamp()-$1>=interval '1 hour'",row['created_at'])
                dead=failures>=8 or row['delivery_count']>=3600 or expired or bool(collection and detail and not detail.get('retryable',True))
                state='SUCCEEDED' if completed else 'DEAD' if dead else 'WAITING'
                delay=retry_delay(identifier,failures,detail or {},
                                  deliveries=row['delivery_count']) if collection and error else 2
                await connection.execute('''update core.dispatch_tasks set state=$2,failure_count=$3,last_error=$4,
                    last_error_detail=$5::jsonb,lease_until=null,lease_token=null,lease_owner=null,
                    next_delivery_at=clock_timestamp()+make_interval(secs=>$6),eligible_at=clock_timestamp()+make_interval(secs=>$6),
                    completed_at=case when $2 in ('SUCCEEDED','DEAD') then clock_timestamp() else null end where dispatch_id=$1::uuid''',identifier,state,failures,error,json.dumps(detail) if detail else None,delay)
                await connection.execute('''insert into core.dispatch_attempts(dispatch_id,delivery_count,generation,outcome,diagnostic,eligible_at)
                    select dispatch_id,delivery_count,generation,$2,$3::jsonb,eligible_at from core.dispatch_tasks where dispatch_id=$1::uuid''',identifier,
                    'SUCCEEDED' if completed else 'DEAD' if dead else 'RETRY' if error else 'WAITING',json.dumps(detail) if detail else None)
                if state=='DEAD':await self.publish_in(connection,identifier,row['kind'],row['aggregate_id'],row['generation'],dead=True)
                return state

    async def recover_due(self,*,limit=100):
        """Publish recovery notifications only; never call a business handler from this scan."""
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                rows=await connection.fetch('''select * from core.dispatch_tasks where tenant_id=$1::uuid and state in ('PENDING','RUNNING','WAITING')
                    and next_delivery_at<=clock_timestamp() and (lease_until is null or lease_until<=clock_timestamp())
                    order by next_delivery_at for update skip locked limit $2''',LOCAL_TENANT_ID,limit)
                for row in rows:
                    generation=row['generation']+1
                    await self.publish_in(connection,str(row['dispatch_id']),row['kind'],row['aggregate_id'],generation)
                    await connection.execute('update core.dispatch_tasks set generation=$2,next_delivery_at=clock_timestamp()+interval \'30 seconds\' where dispatch_id=$1::uuid',row['dispatch_id'],generation)
                return len(rows)

    async def close(self):
        if self._pool is not None:await self._pool.close();self._pool=None

    async def reject(self,record,kind,reason):
        raw=record.value or b''
        digest=hashlib.sha256(raw).hexdigest()
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                await connection.execute('''insert into core.dispatch_rejections(topic,kafka_partition,kafka_offset,value_sha,reason)
                    values($1,$2,$3,$4,$5) on conflict do nothing''',record.topic,record.partition,record.offset,digest,reason)
                contract=CONTRACTS[kind]
                event=EventEnvelope.create(contract.dead_letter_topic,{'rejection':{'topic':record.topic,'partition':record.partition,'offset':record.offset,'sha256':digest,'reason':reason}},
                    dedup_key=f'reject:{record.topic}:{record.partition}:{record.offset}:{digest}',tenant_id=LOCAL_TENANT_ID)
                await PostgresOutboxRepository('').append(event,aggregate_type='dispatch-rejection',aggregate_id=digest,connection=connection)
