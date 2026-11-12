"""Audited recovery generations over unchanged transport and business identity."""
import hashlib
import json
import os
from uuid import UUID

from platforms.shared.adapters.postgres.consumer_repository import PostgresConsumerRepository,TERMINAL
from platforms.shared.kernel.consumer_replay import ConsumerReplayBinding,ConsumerReplayConflict
from platforms.shared.kernel.ids import new_uuid7


class PostgresConsumerReplayRepository(PostgresConsumerRepository):
    async def submit(self,delivery_id,*,reason,request_key):
        delivery_id=str(UUID(str(delivery_id)))
        if (not isinstance(reason,str) or not reason.strip() or len(reason)>500 or '\0' in reason
                or not isinstance(request_key,str) or not request_key.strip() or not 8<=len(request_key)<=120 or '\0' in request_key):
            raise ConsumerReplayConflict('Replay requires a reason and a stable request key')
        reason=reason.strip()
        try:
            reason.encode('utf-8'); request_key.encode('utf-8')
        except UnicodeEncodeError as invalid:
            raise ConsumerReplayConflict('Replay fields require valid UTF-8') from invalid
        identity=hashlib.sha256(json.dumps([self.consumer_name,delivery_id,reason],ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))',f'consumer-replay:{self.tenant_id}:{self.consumer_name}:{request_key}')
                previous=await connection.fetchrow('select * from core.consumer_replay_requests where tenant_id=$1::uuid and consumer_name=$2 and request_key=$3',self.tenant_id,self.consumer_name,request_key)
                if previous:
                    if previous['request_hash']!=identity:
                        raise ConsumerReplayConflict('Replay key belongs to different parameters')
                    return self.request_public(previous)
                original=await connection.fetchrow('select * from core.consumer_deliveries where delivery_id=$1::uuid and tenant_id=$2::uuid and consumer_name=$3 for update',delivery_id,self.tenant_id,self.consumer_name)
                if (original is None or original['state']!='QUARANTINED' or original['replay_generation']!=0
                        or original['topic']!='market.bar.closed.v1'):
                    raise ConsumerReplayConflict('Select an original quarantined closed-bar delivery in this consumer scope')
                if (original['raw_truncated'] or len(original['raw_value'])!=original['raw_size']
                        or hashlib.sha256(original['raw_value']).hexdigest()!=original['raw_sha']
                        or any(original[field] is None for field in ('event_id','event_hash','scope_hash','reference_hash','reference_json'))
                        or original['reason'] in {'TRANSPORT_POSITION_CONFLICT','EVENT_ID_PAYLOAD_CONFLICT','BAR_REVISION_OR_REFERENCE_ALREADY_APPLIED','TENANT_SCOPE_MISMATCH'}):
                    raise ConsumerReplayConflict('Redacted, invalid or conflicting evidence cannot be replayed')
                active=await connection.fetchval("select replay_id from core.consumer_replay_requests where original_delivery_id=$1::uuid and state in ('QUEUED','RUNNING')",delivery_id)
                if active:
                    raise ConsumerReplayConflict('This delivery already has a durable active replay')
                generation=await connection.fetchval('select coalesce(max(replay_generation),0)+1 from core.consumer_deliveries where parent_delivery_id=$1::uuid',delivery_id)
                replay_id,child_id=new_uuid7(),new_uuid7()
                row=await connection.fetchrow("""insert into core.consumer_replay_requests(replay_id,tenant_id,consumer_name,
                    original_delivery_id,replay_delivery_id,generation,request_key,request_hash,reason)
                    values($1::uuid,$2::uuid,$3,$4::uuid,$5::uuid,$6,$7,$8,$9) returning *""",replay_id,self.tenant_id,
                    self.consumer_name,delivery_id,child_id,generation,request_key,identity,reason)
                await connection.execute("""insert into core.consumer_deliveries(delivery_id,tenant_id,consumer_name,topic,kafka_partition,
                    kafka_offset,raw_sha,raw_value,raw_size,raw_truncated,event_id,event_hash,scope_hash,reference_hash,reference_json,
                    replay_generation,parent_delivery_id,replay_request_id,attempt_count,retry_attempt_count,receive_count)
                    select $2::uuid,tenant_id,consumer_name,topic,kafka_partition,kafka_offset,raw_sha,raw_value,raw_size,raw_truncated,
                        event_id,event_hash,scope_hash,reference_hash,reference_json,$3,$1::uuid,$4::uuid,0,0,0
                    from core.consumer_deliveries where delivery_id=$1::uuid""",delivery_id,child_id,generation,replay_id)
                await self.audit(connection,row,'consumer.replay.requested',{'original_reason':original['reason'],
                    'failure_reason':original['failure_reason'],'raw_sha':original['raw_sha'],'reason':reason})
                if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
                    from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
                    await DispatchRepository.enqueue_in(connection,'replay',replay_id,replay_id,{'consumer_name':self.consumer_name})
                return self.request_public(row)

    async def claim(self,worker_id,*,lease_seconds=60,replay_id=None):
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified' and replay_id is None:
            raise ValueError('Unified replay execution requires a Kafka target')
        if not worker_id or len(worker_id)>120 or type(lease_seconds) is not int or not 1<=lease_seconds<=300:
            raise ValueError('Invalid consumer replay lease')
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                row=await connection.fetchrow("""select * from core.consumer_replay_requests where tenant_id=$1::uuid
                    and consumer_name=$2 and ($3::uuid is null or replay_id=$3::uuid) and available_at<=clock_timestamp() and (state='QUEUED' or
                        (state='RUNNING' and lease_until<=clock_timestamp())) order by created_at,replay_id
                    for update skip locked limit 1""",self.tenant_id,self.consumer_name,replay_id)
                if row is None:
                    return None
                child=await connection.fetchrow('select * from core.consumer_deliveries where delivery_id=$1::uuid for update',row['replay_delivery_id'])
                if row['state']=='RUNNING':
                    await self.audit(connection,row,'consumer.replay.interrupted',{'attempt':row['attempt_count'],'error_class':'LEASE_EXPIRED'})
                if child['state'] in TERMINAL or row['attempt_count']>=row['max_attempts']:
                    final=await self._finish(connection,row,child,
                        error=None if child['state'] in TERMINAL else 'REPLAY_RETRY_EXHAUSTED')
                    return {'handled_without_execution':True,'request':self.request_public(final)}
                if row['attempt_count']==0:
                    await connection.execute('update core.consumer_deliveries set retry_started_at=clock_timestamp(),retry_attempt_count=0 where delivery_id=$1::uuid',row['replay_delivery_id'])
                owned=await connection.fetchrow("""update core.consumer_replay_requests set state='RUNNING',attempt_count=attempt_count+1,
                    started_at=coalesce(started_at,clock_timestamp()),lease_token=$2::uuid,lease_owner=$3,
                    lease_until=clock_timestamp()+make_interval(secs=>$4::integer) where replay_id=$1::uuid returning *""",
                    row['replay_id'],new_uuid7(),worker_id,lease_seconds)
                await self.audit(connection,owned,'consumer.replay.claimed',{'attempt':owned['attempt_count'],'owner':worker_id})
                return dict(owned)

    async def owned(self,connection,replay_id,token):
        row=await connection.fetchrow('select * from core.consumer_replay_requests where replay_id=$1::uuid and tenant_id=$2::uuid and consumer_name=$3 for update',replay_id,self.tenant_id,self.consumer_name)
        now=await connection.fetchval('select clock_timestamp()')
        return row if row and row['state']=='RUNNING' and str(row['lease_token'])==str(token) and row['lease_until']>now else None

    async def complete(self,replay_id,token):
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                row=await self.owned(connection,replay_id,token)
                if row is None:
                    return False
                child=await connection.fetchrow('select * from core.consumer_deliveries where delivery_id=$1::uuid for update',row['replay_delivery_id'])
                if child['state'] not in TERMINAL:
                    raise ConsumerReplayConflict('Replay has not reached a durable terminal receipt')
                await self._finish(connection,row,child)
                return True

    async def release(self,replay_id,token,error_class):
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                row=await self.owned(connection,replay_id,token)
                if row is None:
                    return False
                child=await connection.fetchrow('select * from core.consumer_deliveries where delivery_id=$1::uuid for update',row['replay_delivery_id'])
                if child['state'] in TERMINAL or row['attempt_count']>=row['max_attempts']:
                    await self._finish(connection,row,child,error=None if child['state'] in TERMINAL else error_class)
                else:
                    await connection.execute("""update core.consumer_replay_requests set state='QUEUED',lease_token=null,
                        lease_owner=null,lease_until=null,error_class=$2,available_at=clock_timestamp()+interval '1 second'
                        where replay_id=$1::uuid""",row['replay_id'],error_class[:120])
                    await self.audit(connection,row,'consumer.replay.retry_scheduled',{'attempt':row['attempt_count'],'error_class':error_class[:120]})
                return True

    async def original_message(self,owned):
        from types import SimpleNamespace
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                row=await self.owned(connection,owned['replay_id'],owned['lease_token'])
                if row is None:
                    raise ConsumerReplayConflict('Replay ownership expired')
                child=await connection.fetchrow('select * from core.consumer_deliveries where delivery_id=$1::uuid',row['replay_delivery_id'])
                if child['raw_truncated'] or hashlib.sha256(child['raw_value']).hexdigest()!=child['raw_sha']:
                    raise ConsumerReplayConflict('Replay evidence is incomplete or changed')
                return SimpleNamespace(topic=child['topic'],partition=child['kafka_partition'],offset=child['kafka_offset'],value=bytes(child['raw_value']))

    async def get_request(self,replay_id):
        row=await (await self.pool()).fetchrow('select * from core.consumer_replay_requests where replay_id=$1::uuid and tenant_id=$2::uuid and consumer_name=$3',replay_id,self.tenant_id,self.consumer_name)
        return self.request_public(row) if row else None

    async def list_deliveries(self,*,limit=20,offset=0):
        if type(limit) is not int or type(offset) is not int or not 1<=limit<=100 or not 0<=offset<=1000000:
            raise ValueError('Invalid recovery pagination')
        rows=await (await self.pool()).fetch("""select d.delivery_id,d.topic,d.kafka_partition,d.kafka_offset,d.raw_sha,d.raw_size,
            d.raw_truncated,d.state,d.reason,d.failure_reason,d.attempt_count,d.first_seen_at,d.reference_json,
            r.replay_id,r.state as replay_state from core.consumer_deliveries d left join lateral(
                select replay_id,state from core.consumer_replay_requests where original_delivery_id=d.delivery_id
                order by created_at desc,replay_id desc limit 1) r on true
            where d.tenant_id=$1::uuid and d.consumer_name=$2 and d.replay_generation=0 and d.state='QUARANTINED'
            order by d.first_seen_at desc,d.delivery_id desc limit $3 offset $4""",self.tenant_id,self.consumer_name,limit,offset)
        result=[]
        for row in rows:
            value={key:row[key] for key in ('topic','kafka_partition','kafka_offset','raw_sha','raw_size','raw_truncated','state',
                'reason','failure_reason','attempt_count','replay_state')}
            value.update(delivery_id=str(row['delivery_id']),replay_id=str(row['replay_id']) if row['replay_id'] else None,
                first_seen_at=row['first_seen_at'].isoformat(),reference=json.loads(row['reference_json']) if isinstance(row['reference_json'],str) else row['reference_json'])
            result.append(value)
        return result

    async def _finish(self,connection,row,child,*,error=None):
        state=child['state'] if child['state'] in TERMINAL else 'FAILED'
        result=PostgresConsumerRepository.public(child) if child['state'] in TERMINAL else {}
        final=await connection.fetchrow("""update core.consumer_replay_requests set state=$2,result_json=$3::jsonb,error_class=$4,
            completed_at=clock_timestamp(),lease_token=null,lease_owner=null,lease_until=null where replay_id=$1::uuid returning *""",
            row['replay_id'],state,json.dumps(result,allow_nan=False),error)
        await self.audit(connection,final,'consumer.replay.completed',{'state':state,'delivery_id':str(child['delivery_id']),
            'reason':child['reason'],'attempt':row['attempt_count'],'error_class':error})
        return final

    async def audit(self,connection,row,event_type,payload):
        await connection.execute("""insert into core.audit_events(audit_id,tenant_id,aggregate_type,aggregate_id,event_type,payload)
            values($1::uuid,$2::uuid,'consumer_replay',$3,$4,$5::jsonb)""",new_uuid7(),self.tenant_id,str(row['replay_id']),event_type,json.dumps(payload))

    @staticmethod
    def binding(row):
        return ConsumerReplayBinding(str(row['replay_id']),str(row['replay_delivery_id']),str(row['lease_token']),row['generation'])

    @staticmethod
    def request_public(row):
        value={key:str(row[key]) for key in ('replay_id','original_delivery_id','replay_delivery_id')}
        value.update({key:row[key] for key in ('generation','protocol_version','state','attempt_count','max_attempts','reason','error_class')})
        value.update({key:row[key].isoformat() if row[key] else None for key in ('created_at','started_at','completed_at')})
        value['result']=json.loads(row['result_json']) if isinstance(row['result_json'],str) else row['result_json']
        return value
