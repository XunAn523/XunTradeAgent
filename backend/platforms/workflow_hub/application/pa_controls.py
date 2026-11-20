"""Explicit recovery re-enqueues fixed work; unknown billing cannot be retried."""
import json
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID

class PAControls:
    def __init__(self,inputs):self.inputs=inputs
    async def execute(self,request_id,action,key):
        if action not in {'PAUSE','RESUME','CANCEL'} or not 8<=len(key)<=160:raise ValueError('PA_CONTROL_INVALID')
        repo=self.inputs
        async with (await repo.pool()).acquire() as c,c.transaction():
            parent=await c.fetchrow('select * from pa.data_requests where request_id=$1::uuid and tenant_id=$2::uuid for update',request_id,LOCAL_TENANT_ID)
            if parent is None:raise ValueError('PA_REQUEST_NOT_FOUND')
            old=await c.fetchrow('select * from pa.controls where request_id=$1::uuid and idempotency_key=$2',request_id,key)
            if old:
                if old['action']!=action:raise ValueError('PA_CONTROL_KEY_CONFLICT')
                return decoded(old['result'])
            # Pause affects only this dedicated account's ordinary PA work.
            await c.fetchrow('select * from pa.account_bindings where account_id=$1 for update',parent['account_id'])
            run=await c.fetchrow('select * from pa.runs where run_id=$1::uuid for update',request_id)
            previous=run['state'] if run else parent['state']
            if action=='RESUME':
                if previous!='PAUSED':raise ValueError('PA_RESUME_REQUIRES_PAUSE')
                if await c.fetchval("select exists(select 1 from pa.model_calls where run_id=$1::uuid and state in ('IN_FLIGHT','UNKNOWN','INVALID'))",request_id):raise ValueError('PA_UNKNOWN_MODEL_RESULT_NO_RETRY')
                pause=await c.fetchrow("select previous_state from pa.controls where request_id=$1::uuid and action='PAUSE' order by created_at desc limit 1",request_id)
                if pause is None:raise ValueError('PA_RESUME_ORIGIN_REQUIRED')
                state=pause['previous_state']
                if state not in {'QUEUED','WAITING_DATA','ANALYZING','WAITING_APPROVAL','APPROVED','EXECUTING','OBSERVING'}:raise ValueError('PA_RESUME_STATE_UNSUPPORTED')
                await c.execute("update pa.account_bindings set state='ACTIVE' where account_id=$1",parent['account_id'])
                if run:
                    await c.execute('update pa.runs set state=$2,reason=null,updated_at=clock_timestamp() where run_id=$1::uuid',request_id,state)
                    await c.execute("update pa.data_requests set state='ANALYZING',reason=null where request_id=$1::uuid",request_id)
                    if state=='ANALYZING':
                        phase='DECISION' if await c.fetchval("select exists(select 1 from pa.stage_results where run_id=$1::uuid and stage='DIAGNOSIS')",request_id) else 'DIAGNOSIS'
                        await repo.enqueue_in(c,'pa-workflow',request_id,'pa-resume:'+request_id+':'+key,{'request_id':request_id,'phase':phase})
                    elif state=='APPROVED':await repo.enqueue_in(c,'pa-workflow',request_id,'pa-resume:'+request_id+':'+key,{'request_id':request_id,'phase':'EXECUTION','plan_id':str(run['current_plan_id'])})
                else:
                    dispatch=await repo.enqueue_in(c,'pa-workflow',request_id,'pa-resume:'+request_id+':'+key,{'request_id':request_id,'phase':'DATA'})
                    await c.execute("update pa.data_requests set state='QUEUED',reason=null,dispatch_id=$2::uuid where request_id=$1::uuid",request_id,dispatch)
            else:
                if previous in {'CANCELLED','FAILED','STOPPED'}:raise ValueError('PA_CONTROL_TERMINAL_RUN')
                state='PAUSED' if action=='PAUSE' else 'CANCELLED'
                if previous==state:raise ValueError('PA_CONTROL_ALREADY_APPLIED')
                await c.execute("update pa.account_bindings set state='PAUSED' where account_id=$1",parent['account_id'])
                await c.execute('update pa.data_requests set state=$2,reason=$3,updated_at=clock_timestamp() where request_id=$1::uuid',request_id,state,'PA_USER_'+action)
                if run:await c.execute('update pa.runs set state=$2,reason=$3,updated_at=clock_timestamp() where run_id=$1::uuid',request_id,state,'PA_USER_'+action)
                if action=='CANCEL':
                    from platforms.workflow_hub.application.pa_orders import PAOrders
                    orders=await c.fetch('''select o.order_id,i.execution_context->'pa_plan'->>'run_id' as origin_run from trading.orders o
                        join trading.order_intents i using(order_intent_id) where i.account_id=$1 and i.source_type='AGENT'
                        and i.execution_context ? 'pa_plan' and o.status in ('ACCEPTED','PARTIALLY_FILLED') order by o.order_id''',parent['account_id'])
                    for order in orders:await PAOrders(repo).cancel_in(c,order['origin_run'],str(order['order_id']),'RUN_CANCEL')
            result={'request_id':request_id,'action':action,'state':state,'protective_exits_remain_managed':True}
            await c.execute('insert into pa.controls(request_id,idempotency_key,action,previous_state,result) values($1::uuid,$2,$3,$4,$5::jsonb)',request_id,key,action,previous,json.dumps(result))
            return result
