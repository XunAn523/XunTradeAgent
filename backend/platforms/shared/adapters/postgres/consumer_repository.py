"""Durable delivery evidence and transactional, revision-aware Paper effects."""
import asyncio
import hashlib
import json

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.kernel.consumer_replay import ConsumerReplayLeaseLost


TERMINAL={'SUCCEEDED','QUARANTINED'}


class PostgresConsumerRepository:
    def __init__(self,database_url,*,consumer_name='paper-matching-v1',tenant_id=LOCAL_TENANT_ID,replay=None):
        if not consumer_name or len(consumer_name)>160:
            raise ValueError('invalid consumer identity')
        self._database_url,self.consumer_name,self.tenant_id=database_url,consumer_name,tenant_id
        self._pool=None
        self._guard=asyncio.Lock()
        self.replay=replay

    async def pool(self):
        if self._pool is None:
            async with self._guard:
                if self._pool is None:
                    import asyncpg
                    self._pool=await asyncpg.create_pool(self._database_url,min_size=1,max_size=5,timeout=5,command_timeout=5,
                        server_settings={'statement_timeout':'5000','lock_timeout':'5000','idle_in_transaction_session_timeout':'45000'})
        return self._pool

    async def close(self):
        if self._pool is not None:
            await self._pool.close()
            self._pool=None

    async def now(self):
        return await (await self.pool()).fetchval('select clock_timestamp()')

    async def _replay_guard(self,connection):
        if self.replay is None:
            return
        row=await connection.fetchrow('''select * from core.consumer_replay_requests where replay_id=$1::uuid
            and tenant_id=$2::uuid and consumer_name=$3 for update''',self.replay.replay_id,self.tenant_id,self.consumer_name)
        current=await connection.fetchval('select clock_timestamp()')
        if (row is None or row['state']!='RUNNING' or str(row['lease_token'])!=self.replay.token
                or row['lease_until']<=current or str(row['replay_delivery_id'])!=self.replay.delivery_id
                or row['generation']!=self.replay.generation):
            raise ConsumerReplayLeaseLost('Consumer replay ownership expired or changed')
        return row

    async def observe(self,*,topic,partition,offset,raw,event=None,event_hash=None,scope_hash=None,
                      reference=None,reference_hash=None,reason=None,redact=False):
        if type(partition) is not int or partition<0 or type(offset) is not int or not 0<=offset<2**63 or not topic or len(topic)>249:
            raise ValueError('invalid Kafka delivery position')
        sha=hashlib.sha256(raw).hexdigest()
        pool=await self.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                ownership=await self._replay_guard(connection)
                if self.replay:
                    original=await connection.fetchrow('select topic,kafka_partition,kafka_offset,raw_sha from core.consumer_deliveries where delivery_id=$1::uuid',self.replay.delivery_id)
                    if original is None or tuple(original)!=(topic,partition,offset,sha):
                        raise ConsumerReplayLeaseLost('Consumer replay transport input changed')
                position=json.dumps([self.tenant_id,self.consumer_name,topic,partition,offset])
                await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','consumer-position:'+position)
                conflict=await connection.fetchval("""select exists(select 1 from core.consumer_deliveries where tenant_id=$1::uuid
                    and consumer_name=$2 and topic=$3 and kafka_partition=$4 and kafka_offset=$5 and raw_sha<>$6)""",
                    self.tenant_id,self.consumer_name,topic,partition,offset,sha)
                reason='TRANSPORT_POSITION_CONFLICT' if conflict else reason
                row=await connection.fetchrow("""insert into core.consumer_deliveries(delivery_id,tenant_id,consumer_name,topic,
                    kafka_partition,kafka_offset,raw_sha,raw_value,raw_size,raw_truncated,event_id,event_hash,scope_hash,
                    reference_hash,reference_json,state,reason,completed_at,replay_generation,parent_delivery_id,replay_request_id)
                    values ($1::uuid,$2::uuid,$3,$4,$5,$6,$7,$8,$9,$10,$11::uuid,$12,$13,$14,$15::jsonb,
                        case when $16::text is null then 'RECEIVED' else 'QUARANTINED' end,$16,
                        case when $16::text is null then null else now() end,$17,$18::uuid,$19::uuid)
                    on conflict(tenant_id,consumer_name,topic,kafka_partition,kafka_offset,raw_sha,replay_generation)
                    do update set last_seen_at=now(),receive_count=core.consumer_deliveries.receive_count+1,
                        state=case when core.consumer_deliveries.state not in ('SUCCEEDED','QUARANTINED') and excluded.state='QUARANTINED'
                            then 'QUARANTINED' else core.consumer_deliveries.state end,
                        reason=case when core.consumer_deliveries.state not in ('SUCCEEDED','QUARANTINED') and excluded.state='QUARANTINED'
                            then excluded.reason else core.consumer_deliveries.reason end,
                        completed_at=case when core.consumer_deliveries.state not in ('SUCCEEDED','QUARANTINED') and excluded.state='QUARANTINED'
                            then clock_timestamp() else core.consumer_deliveries.completed_at end,
                        attempt_count=core.consumer_deliveries.attempt_count+case when core.consumer_deliveries.state in ('SUCCEEDED','QUARANTINED') then 0 else 1 end,
                        retry_attempt_count=core.consumer_deliveries.retry_attempt_count+case when core.consumer_deliveries.state in ('SUCCEEDED','QUARANTINED') then 0 else 1 end
                    returning *""",new_uuid7(),self.tenant_id,self.consumer_name,topic,partition,offset,sha,
                    b'' if redact else raw[:256*1024],len(raw),redact or len(raw)>256*1024,
                    str(event.event_id) if event else None,event_hash,scope_hash,reference_hash,json.dumps(reference) if reference else None,reason,
                    self.replay.generation if self.replay else 0,ownership['original_delivery_id'] if ownership else None,
                    self.replay.replay_id if self.replay else None)
                if self.replay and (str(row['delivery_id'])!=self.replay.delivery_id or row['raw_sha']!=sha
                        or (event is not None and row['event_hash']!=event_hash)):
                    raise ConsumerReplayLeaseLost('Consumer replay input identity changed')
                if row['state'] not in TERMINAL and event:
                    await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','consumer-event:'+self.tenant_id+self.consumer_name+str(event.event_id))
                    previous=await connection.fetchrow("""select event_hash from core.consumer_event_identities
                        where tenant_id=$1::uuid and consumer_name=$2 and event_id=$3::uuid""",self.tenant_id,self.consumer_name,str(event.event_id))
                    if previous and previous['event_hash']!=event_hash:
                        row=await self._terminal(connection,row,'QUARANTINED','EVENT_ID_PAYLOAD_CONFLICT',{})
                    elif previous is None:
                        await connection.execute("""insert into core.consumer_event_identities(tenant_id,consumer_name,event_id,event_hash,
                            scope_hash,first_delivery_id) values ($1::uuid,$2,$3::uuid,$4,$5,$6::uuid)""",self.tenant_id,self.consumer_name,
                            str(event.event_id),event_hash,scope_hash,row['delivery_id'])
        return self.public(row)

    async def duplicate(self,delivery_id):
        pool=await self.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                row=await self._lock(connection,delivery_id)
                if row['state'] in TERMINAL:
                    return self.public(row)
                await self._scope_lock(connection,row)
                value=await self._existing(connection,row)
                return self.public(value) if value else None

    async def apply(self,delivery_id,effects):
        pool=await self.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                row=await self._lock(connection,delivery_id)
                if row['state'] in TERMINAL:
                    return self.public(row)
                await self._scope_lock(connection,row)
                previous=await self._existing(connection,row)
                if previous:
                    return self.public(previous)
                result=await effects(connection)
                await self._replay_guard(connection)
                reference=json.loads(row['reference_json']) if isinstance(row['reference_json'],str) else row['reference_json']
                await connection.execute("""insert into core.consumer_market_effects(tenant_id,consumer_name,scope_hash,
                    reference_hash,first_revision,first_event_id,first_delivery_id,result_json)
                    values ($1::uuid,$2,$3,$4,$5,$6::uuid,$7::uuid,$8::jsonb)""",self.tenant_id,self.consumer_name,row['scope_hash'],
                    row['reference_hash'],reference['revision'],row['event_id'],row['delivery_id'],json.dumps(result,allow_nan=False))
                return self.public(await self._terminal(connection,row,'SUCCEEDED',None,result))

    async def wait(self,delivery_id,*,reason,max_seconds,max_attempts):
        pool=await self.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await self._lock(connection,delivery_id)
                row=await connection.fetchrow("""update core.consumer_deliveries set
                    state=case when clock_timestamp()-retry_started_at>=make_interval(secs=>$4::integer) or retry_attempt_count>=$5 then 'QUARANTINED' else 'WAITING_FOR_DATA' end,
                    reason=case when clock_timestamp()-retry_started_at>=make_interval(secs=>$4::integer) then 'DATA_WAIT_TIMEOUT'
                        when retry_attempt_count>=$5 then 'PROCESSING_RETRY_LIMIT' else $3 end,failure_reason=$3,
                    completed_at=case when clock_timestamp()-retry_started_at>=make_interval(secs=>$4::integer) or retry_attempt_count>=$5 then now() else null end
                    where delivery_id=$1::uuid and tenant_id=$2::uuid and consumer_name=$6 and state not in ('SUCCEEDED','QUARANTINED') returning *""",
                    delivery_id,self.tenant_id,reason,max_seconds,max_attempts,self.consumer_name)
        return self.public(row) if row else await self.get(delivery_id)

    async def quarantine(self,delivery_id,reason):
        pool=await self.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                row=await self._lock(connection,delivery_id)
                return self.public(await self._terminal(connection,row,'QUARANTINED',reason,{})) if row['state'] not in TERMINAL else self.public(row)

    async def get(self,delivery_id):
        pool=await self.pool()
        row=await pool.fetchrow('select * from core.consumer_deliveries where delivery_id=$1::uuid and tenant_id=$2::uuid and consumer_name=$3',delivery_id,self.tenant_id,self.consumer_name)
        return self.public(row) if row else None

    async def _lock(self,connection,delivery_id):
        await self._replay_guard(connection)
        if self.replay and str(delivery_id)!=self.replay.delivery_id:
            raise ConsumerReplayLeaseLost('Replay delivery scope changed')
        row=await connection.fetchrow('select * from core.consumer_deliveries where delivery_id=$1::uuid and tenant_id=$2::uuid and consumer_name=$3 for update',delivery_id,self.tenant_id,self.consumer_name)
        if row is None:
            raise ValueError('consumer delivery was not found')
        return row

    async def _scope_lock(self,connection,row):
        if not row['scope_hash']:
            raise ValueError('unvalidated delivery has no business effect scope')
        await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','consumer-scope:'+self.tenant_id+self.consumer_name+row['scope_hash'])

    async def _existing(self,connection,row):
        previous=await connection.fetchrow('select * from core.consumer_market_effects where tenant_id=$1::uuid and consumer_name=$2 and scope_hash=$3',self.tenant_id,self.consumer_name,row['scope_hash'])
        if previous is None:
            return None
        if previous['reference_hash']==row['reference_hash']:
            return await self._terminal(connection,row,'SUCCEEDED','DUPLICATE_BAR',{'matched_count':0,'duplicate_of':str(previous['first_delivery_id'])})
        return await self._terminal(connection,row,'QUARANTINED','BAR_REVISION_OR_REFERENCE_ALREADY_APPLIED',{})

    @staticmethod
    async def _terminal(connection,row,state,reason,result):
        return await connection.fetchrow("""update core.consumer_deliveries set state=$2,reason=$3,result_json=$4::jsonb,
            completed_at=now() where delivery_id=$1::uuid returning *""",row['delivery_id'],state,reason,json.dumps(result,allow_nan=False))

    @staticmethod
    def public(row):
        result=json.loads(row['result_json']) if isinstance(row['result_json'],str) else row['result_json']
        return {'delivery_id':str(row['delivery_id']),'state':row['state'],'reason':row['reason'],
                'attempt_count':row['attempt_count'],'retry_attempt_count':row['retry_attempt_count'],
                'failure_reason':row['failure_reason'],'receive_count':row['receive_count'],'result':result}
