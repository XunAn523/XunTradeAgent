"""Tenant-scoped collection operations; original dead tasks remain immutable."""
import hashlib,json
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository,decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.errors import DataHubError
from platforms.shared.kernel.ids import new_uuid7

KINDS=('market-interactive','market-detail','market-background')

class CollectionTaskNotFound(DataHubError):
    code='COLLECTION_TASK_NOT_FOUND';status_code=404
class CollectionRedriveConflict(DataHubError):
    code='COLLECTION_REDRIVE_CONFLICT';status_code=409
class CollectionRedriveInvalid(DataHubError):
    code='COLLECTION_REDRIVE_INVALID';status_code=422


class CollectionTasks(DispatchRepository):
    async def list(self,*,state=None,limit=20,offset=0):
        if state not in {None,'PENDING','RUNNING','WAITING','SUCCEEDED','DEAD'} or not 1<=limit<=100 or not 0<=offset<=1000000:
            raise CollectionRedriveInvalid('Invalid collection query bounds')
        async with (await self.pool()).acquire() as connection,connection.transaction(isolation='repeatable_read',readonly=True):
            rows=await connection.fetch('''select d.dispatch_id,d.kind,d.state,d.failure_count,d.delivery_count,d.created_at,d.completed_at,
                d.eligible_at,d.last_error,d.last_error_detail,d.payload->>'kind' as job_kind,
                coalesce(d.payload->>'provider_id',d.payload#>>'{bars_query,provider_id}') as provider_id,
                coalesce(d.payload->>'instrument_id',d.payload#>>'{bars_query,instrument_id}') as instrument_id,
                r.new_dispatch_id as redriven_as,n.state as successor_state
                from core.dispatch_tasks d left join core.collection_redrives r on r.original_dispatch_id=d.dispatch_id and r.tenant_id=d.tenant_id
                left join core.dispatch_tasks n on n.dispatch_id=r.new_dispatch_id
                where d.tenant_id=$1::uuid and d.kind=any($2::text[]) and ($3::text is null or d.state=$3)
                order by d.created_at desc,d.dispatch_id desc limit $4 offset $5''',LOCAL_TENANT_ID,list(KINDS),state,limit,offset)
            total=await connection.fetchval('select count(*) from core.dispatch_tasks where tenant_id=$1::uuid and kind=any($2::text[]) and ($3::text is null or state=$3)',LOCAL_TENANT_ID,list(KINDS),state)
        items=[dict(row) for row in rows]
        for item in items:
            if isinstance(item['last_error_detail'],str):item['last_error_detail']=json.loads(item['last_error_detail'])
        return {'items':items,'total':total,'limit':limit,'offset':offset}

    async def attempts(self,identifier,*,limit=20,offset=0):
        if not 1<=limit<=100 or not 0<=offset<=1000000:raise CollectionRedriveInvalid('Invalid attempt page bounds')
        pool=await self.pool()
        if not await pool.fetchval('select exists(select 1 from core.dispatch_tasks where dispatch_id=$1::uuid and tenant_id=$2::uuid and kind=any($3::text[]))',identifier,LOCAL_TENANT_ID,list(KINDS)):
            raise CollectionTaskNotFound('Collection task was not found')
        rows=await pool.fetch('select delivery_count,generation,outcome,diagnostic,eligible_at,completed_at from core.dispatch_attempts where dispatch_id=$1::uuid order by delivery_count desc limit $2 offset $3',identifier,limit,offset)
        items=[dict(row) for row in rows]
        for item in items:
            if isinstance(item['diagnostic'],str):item['diagnostic']=json.loads(item['diagnostic'])
        return {'items':items,'limit':limit,'offset':offset}

    async def redrive(self,identifier,*,key,reason):
        reason=reason.strip()
        if not reason or len(reason)>500 or not 8<=len(key)<=120:raise CollectionRedriveInvalid('Provide a reason and a bounded idempotency key')
        request_hash=hashlib.sha256(json.dumps({'original':identifier,'reason':reason},sort_keys=True).encode()).hexdigest()
        async with (await self.pool()).acquire() as connection,connection.transaction():
            await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','collection-redrive-key:'+key)
            prior=await connection.fetchrow('select * from core.collection_redrives where tenant_id=$1::uuid and idempotency_key=$2',LOCAL_TENANT_ID,key)
            if prior:
                if prior['request_hash']!=request_hash:raise CollectionRedriveConflict('Idempotency key was used for a different recovery request')
                return dict(prior)
            original=await connection.fetchrow('select * from core.dispatch_tasks where tenant_id=$1::uuid and dispatch_id=$2::uuid and kind=any($3::text[]) for update',LOCAL_TENANT_ID,identifier,list(KINDS))
            if original is None:raise CollectionTaskNotFound('Collection task was not found')
            if original['state']!='DEAD':raise CollectionRedriveConflict('Only a terminal failed collection can be redriven')
            if await connection.fetchval('select exists(select 1 from core.collection_redrives where tenant_id=$1::uuid and original_dispatch_id=$2::uuid)',LOCAL_TENANT_ID,identifier):
                raise CollectionRedriveConflict('A successor already exists; inspect that task before creating another recovery')
            task=await self.enqueue_in(connection,original['kind'],original['aggregate_id'],'collection-redrive:'+identifier,decoded(original['payload']))
            row=await connection.fetchrow('''insert into core.collection_redrives(redrive_id,tenant_id,original_dispatch_id,new_dispatch_id,idempotency_key,request_hash,reason)
                values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5,$6,$7) returning *''',new_uuid7(),LOCAL_TENANT_ID,identifier,task,key,request_hash,reason)
            return dict(row)
