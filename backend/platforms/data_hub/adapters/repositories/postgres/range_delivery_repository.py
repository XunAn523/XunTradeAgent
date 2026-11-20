"""Data-demand identity, fenced captures and transactional Kafka handoff."""
import json

from platforms.data_hub.domain.range_delivery import identity
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository,decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7


class RangeDeliveryRepository(DispatchRepository):
    async def get(self,delivery_id):
        row=await (await self.pool()).fetchrow('''select r.*,p.state as projection_state from market.range_deliveries r
            left join core.analytics_projections p using(projection_id) where r.delivery_id=$1::uuid and r.tenant_id=$2::uuid''',delivery_id,LOCAL_TENANT_ID)
        if row is None:return None
        result=dict(row)
        for field in ('request','plan','manifest'):
            body=decoded(row[field]);result[field]=body
            if body is not None and identity(body)!=row[field+'_hash']:raise ValueError('DATA_RANGE_'+field.upper()+'_IDENTITY_CHANGED')
        for field in ('delivery_id','dispatch_id','batch_id','snapshot_id','projection_id','last_request_dispatch_id'):
            if result[field] is not None:result[field]=str(result[field])
        return result

    async def request(self,request,key,context):
        if not key.strip() or not 8<=len(key)<=160:raise ValueError('DATA_RANGE_REQUEST_KEY_INVALID')
        body=request.to_dict();checksum=identity(body)
        async with (await self.pool()).acquire() as c,c.transaction():
            await self.fence(c,context['_lease']['dispatch_id'],context['_lease']['token'])
            pa=context.get('consumer')=='PA'
            if pa:
                run=await c.fetchrow('select * from pa.data_requests where request_id=$1::uuid and tenant_id=$2::uuid for share',context['run_id'],LOCAL_TENANT_ID)
                if (run is None or run['state'] not in {'QUEUED','WAITING_DATA'} or str(run['dispatch_id'])!=context['_lease']['dispatch_id']
                        or decoded(run['request'])['instrument_id']!=request.instrument_id or request.provider_id!='parquet_replay'):
                    raise ValueError('DATA_RANGE_PA_PARENT_NOT_CURRENT')
            else:
                run=await c.fetchrow('select * from workflow.runs where run_id=$1::uuid and tenant_id=$2::uuid for share',context['run_id'],LOCAL_TENANT_ID)
                if (run is None or run['state']!='RUNNING' or run['generation']!=context['generation'] or run['stage']!=str(context['stage'])
                        or str(run['current_step_id'])!=context['step_id'] or str(context['stage']) not in {'DATA_CHECK','INDEPENDENT_VALIDATION'}):
                    raise ValueError('DATA_RANGE_PARENT_NOT_CURRENT')
            await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','data-range-series:'+request.provider_id+':'+request.instrument_id+':1d')
            await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','data-range:'+key)
            row=await c.fetchrow('select * from market.range_deliveries where tenant_id=$1::uuid and request_key=$2',LOCAL_TENANT_ID,key)
            if row:
                if row['request_hash']!=checksum:raise ValueError('DATA_RANGE_REQUEST_PARAMETERS_CHANGED')
                identifier=str(row['delivery_id'])
            else:
                active=await c.fetchval("""select count(*) from market.range_deliveries where tenant_id=$1::uuid
                    and request->>'provider_id'=$2 and request->>'instrument_id'=$3 and state not in ('READY','FAILED')""",LOCAL_TENANT_ID,request.provider_id,request.instrument_id)
                if active>=100:raise ValueError('DATA_RANGE_SERIES_CAPACITY_EXCEEDED')
                identifier=new_uuid7()
                await c.execute('''insert into market.range_deliveries(delivery_id,tenant_id,request_key,request,request_hash,state,last_request_dispatch_id)
                    values($1::uuid,$2::uuid,$3,$4::jsonb,$5,'REQUESTED',$6::uuid)''',identifier,LOCAL_TENANT_ID,key,json.dumps(body),checksum,context['_lease']['dispatch_id'])
                dispatch=await self.enqueue_in(c,'market-background',identifier,'data-range:'+identifier+':0',{
                    'kind':'workflow-range','delivery_id':identifier,'generation':0})
                await c.execute('update market.range_deliveries set dispatch_id=$2::uuid where delivery_id=$1::uuid',identifier,dispatch)
            if (row and row['state'] not in {'READY','FAILED','WAITING_WINDOW'}
                    and str(row['last_request_dispatch_id'])!=context['_lease']['dispatch_id']):
                task=await c.fetchrow('select state from core.dispatch_tasks where dispatch_id=$1',row['dispatch_id'])
                if task and (task['state']=='DEAD' or (task['state']=='SUCCEEDED' and row['state']=='WAITING_METADATA')) and row['generation']<3:
                    generation=row['generation']+1
                    dispatch=await self.enqueue_in(c,'market-background',identifier,'data-range:'+identifier+':'+str(generation),{
                        'kind':'workflow-range','delivery_id':identifier,'generation':generation})
                    await c.execute("update market.range_deliveries set generation=$2,dispatch_id=$3::uuid,last_request_dispatch_id=$4::uuid,state='REQUESTED',reason=null,updated_at=clock_timestamp() where delivery_id=$1::uuid",identifier,generation,dispatch,context['_lease']['dispatch_id'])
                elif task and task['state']=='DEAD' and row['generation']>=3:
                    await c.execute("update market.range_deliveries set state='FAILED',reason='RANGE_REOPEN_LIMIT_REACHED',updated_at=clock_timestamp() where delivery_id=$1::uuid",identifier)
            if pa:
                await c.execute('insert into pa.range_consumers(delivery_id,request_id) values($1::uuid,$2::uuid) on conflict do nothing',identifier,context['run_id'])
            else:
                await c.execute('''insert into market.range_consumers(delivery_id,run_id,generation,stage) values($1::uuid,$2::uuid,$3,$4)
                    on conflict do nothing''',identifier,context['run_id'],context['generation'],str(context['stage']))
        return await self.get(identifier)

    async def fenced(self,c,grant):
        await self.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
        payload=grant['payload']
        if payload.get('kind')!='workflow-range' or type(payload.get('generation')) is not int:raise ValueError('DATA_RANGE_DISPATCH_SCOPE_INVALID')
        row=await c.fetchrow('select * from market.range_deliveries where delivery_id=$1::uuid and tenant_id=$2::uuid for update',payload['delivery_id'],LOCAL_TENANT_ID)
        if row is None or row['generation']!=payload['generation'] or str(row['dispatch_id'])!=str(grant['dispatch_id']):
            raise ValueError('DATA_RANGE_OWNER_OR_GENERATION_CHANGED')
        return row

    async def release_windows(self,*,limit=100):
        """Only enqueue Kafka commands when a declared future window has closed."""
        if type(limit) is not int or not 1<=limit<=100:raise ValueError('DATA_RANGE_RELEASE_LIMIT_INVALID')
        released=[]
        async with (await self.pool()).acquire() as c,c.transaction():
            rows=await c.fetch('''select d.* from market.range_deliveries d join core.dispatch_tasks t on t.dispatch_id=d.dispatch_id
                where d.tenant_id=$1::uuid and d.state='WAITING_WINDOW' and t.state in ('SUCCEEDED','DEAD')
                and (d.plan->>'last_required_close')::timestamptz<=clock_timestamp()
                and exists(select 1 from market.range_consumers s join workflow.runs r using(run_id)
                    where s.delivery_id=d.delivery_id and s.generation=r.generation and s.stage=r.stage
                    and r.state in ('RUNNING','QUEUED','WAITING','OBSERVING'))
                order by d.created_at limit $2 for update of d skip locked''',LOCAL_TENANT_ID,limit)
            for row in rows:
                identifier=str(row['delivery_id'])
                dispatch=await self.enqueue_in(c,'market-background',identifier,
                    'data-range-window:'+identifier+':'+str(row['generation']),{
                        'kind':'workflow-range','delivery_id':identifier,'generation':row['generation']})
                await c.execute("""update market.range_deliveries set dispatch_id=$2::uuid,state='REQUESTED',reason=null,
                    updated_at=clock_timestamp() where delivery_id=$1::uuid""",identifier,dispatch)
                released.append(identifier)
        return released

    async def status(self,grant,state,reason,*,plan=None):
        async with (await self.pool()).acquire() as c,c.transaction():
            row=await self.fenced(c,grant)
            if row['state']=='READY':return
            if plan is not None and row['plan_hash'] is not None and row['plan_hash']!=identity(plan):raise ValueError('DATA_RANGE_PLAN_CHANGED')
            await c.execute('''update market.range_deliveries set state=$2,reason=$3,attempts=attempts+1,
                plan=coalesce(plan,$4::jsonb),plan_hash=coalesce(plan_hash,$5),updated_at=clock_timestamp() where delivery_id=$1''',
                row['delivery_id'],state,reason,json.dumps(plan) if plan is not None else None,identity(plan) if plan is not None else None)

    async def capture(self,grant,batch_id,body):
        async with (await self.pool()).acquire() as c,c.transaction():
            row=await self.fenced(c,grant)
            prior=await c.fetchrow('select * from market.range_captures where delivery_id=$1 and generation=$2',row['delivery_id'],row['generation'])
            if prior:
                if prior['body_hash']!=identity(body):raise ValueError('DATA_RANGE_CAPTURE_CHANGED')
            else:
                await c.execute('''insert into market.range_captures(delivery_id,generation,batch_id,body,body_hash)
                    values($1,$2,$3::uuid,$4::jsonb,$5)''',row['delivery_id'],row['generation'],batch_id,json.dumps(body),identity(body))
                await c.execute("update market.range_deliveries set batch_id=$2::uuid,state='WAITING_CH',reason='EXACT_RANGE_NOT_VERIFIED',updated_at=clock_timestamp() where delivery_id=$1",row['delivery_id'],batch_id)

    async def get_capture(self,delivery_id,generation):
        row=await (await self.pool()).fetchrow('select * from market.range_captures where delivery_id=$1::uuid and generation=$2',delivery_id,generation)
        if row is None:return None
        body=decoded(row['body'])
        if identity(body)!=row['body_hash']:raise ValueError('DATA_RANGE_CAPTURE_HASH_CHANGED')
        return {**dict(row),'body':body}

    async def complete(self,grant,snapshot,manifest,projection_id):
        async with (await self.pool()).acquire() as c,c.transaction():
            row=await self.fenced(c,grant)
            if row['state']=='READY':
                if row['manifest_hash']!=identity(manifest):raise ValueError('DATA_RANGE_ACCEPTED_MANIFEST_CHANGED')
                return
            await c.execute('''update market.range_deliveries set state='READY',reason=null,snapshot_id=$2::uuid,
                projection_id=$3::uuid,manifest=$4::jsonb,manifest_hash=$5,updated_at=clock_timestamp() where delivery_id=$1''',
                row['delivery_id'],snapshot['snapshot_id'],projection_id,json.dumps(manifest),identity(manifest))
            consumers=await c.fetch('''select s.*,r.state from market.range_consumers s join workflow.runs r using(run_id)
                where s.delivery_id=$1 and r.generation=s.generation and r.stage=s.stage
                and r.state in ('RUNNING','WAITING','OBSERVING')''',row['delivery_id'])
            for consumer in consumers:
                await self.enqueue_in(c,'workflow-wake',str(consumer['run_id']),
                    'range:'+str(row['delivery_id'])+':'+str(consumer['run_id'])+':'+str(consumer['generation'])+':'+consumer['stage'],{
                        'run_id':str(consumer['run_id']),'generation':consumer['generation'],'stage':consumer['stage'],'projection_id':projection_id})
            if await c.fetchval("select to_regclass('pa.range_consumers') is not null"):
                pa_consumers=await c.fetch('''select r.request_id from pa.range_consumers s join pa.data_requests r using(request_id)
                    where s.delivery_id=$1 and r.state in ('QUEUED','WAITING_DATA')''',row['delivery_id'])
                for consumer in pa_consumers:
                    await self.enqueue_in(c,'pa-workflow',str(consumer['request_id']),
                        'pa-range:'+str(row['delivery_id'])+':'+str(consumer['request_id']),{
                            'request_id':str(consumer['request_id']),'phase':'DATA','delivery_id':str(row['delivery_id'])})
