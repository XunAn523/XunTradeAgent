"""Order lifecycle views and Kafka controls over the existing Paper ledger."""
from datetime import datetime
import json
from decimal import Decimal
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.application.pa_plans import checked
from platforms.workflow_hub.application.pa_close_boundary import close_status, TIMEOUT

async def schedule_expiry(c,repo,plan_id,run_id,expires):
    previous=await c.fetchrow('select * from pa.expiry_requests where plan_id=$1::uuid',plan_id)
    if previous:return str(previous['dispatch_id'])
    dispatch=await repo.enqueue_in(c,'pa-workflow',run_id,'pa-expiry:'+plan_id,{'request_id':run_id,'phase':'PLAN_EXPIRY','plan_id':plan_id})
    # The existing dispatch recovery publishes at eligibility; it never runs
    # business cancellation while scanning PostgreSQL.
    await c.execute('update core.dispatch_tasks set eligible_at=$2,next_delivery_at=$2 where dispatch_id=$1::uuid',dispatch,expires)
    await c.execute('insert into pa.expiry_requests(plan_id,dispatch_id,expires_at) values($1::uuid,$2::uuid,$3)',plan_id,dispatch,expires)
    return dispatch

async def register_existing_expiries(repo,limit=100):
    if type(limit) is not int or not 1<=limit<=100:raise ValueError('PA_EXPIRY_SCAN_LIMIT')
    async with (await repo.pool()).acquire() as c,c.transaction():
        rows=await c.fetch('''select p.plan_id,p.run_id,p.body,p.plan_hash from pa.plan_versions p join pa.runs r using(run_id)
            where r.tenant_id=$1::uuid and p.body->>'action'<>'NO_TRADE'
            and not exists(select 1 from pa.expiry_requests x where x.plan_id=p.plan_id)
            order by p.created_at,p.plan_id limit $2 for update of p skip locked''',LOCAL_TENANT_ID,limit)
        for row in rows:
            body=checked(row,'body','plan_hash')
            await schedule_expiry(c,repo,str(row['plan_id']),str(row['run_id']),datetime.fromisoformat(body['valid_until']))
        return len(rows)

class PAOrders:
    def __init__(self,inputs,ledger=None):self.inputs,self.ledger=inputs,ledger

    async def request_cancel(self,run_id,order_id,key):
        repo=self.inputs;request={'action':'CANCEL_ORDER','order_id':order_id}
        async with (await repo.pool()).acquire() as c,c.transaction():
            await repo._run(c,run_id)
            old=await repo._command(c,run_id,key,request)
            if old:return old
            command=await self.cancel_in(c,run_id,order_id,'HUMAN')
            return await repo._save_command(c,run_id,key,request,command)

    async def cancel_in(self,c,run_id,order_id,initiator):
        row=await c.fetchrow('''select i.account_id,i.source_type,i.execution_context,o.broker_id,a.principal_id from trading.orders o
            join trading.order_intents i using(order_intent_id) join trading.accounts a using(account_id)
            join pa.runs r on r.run_id=$2::uuid and r.account_id=i.account_id
            where o.order_id=$1::uuid and r.tenant_id=$3::uuid and i.tenant_id=$3::uuid and a.tenant_id=$3::uuid''',order_id,run_id,LOCAL_TENANT_ID)
        marker=decoded(row['execution_context']).get('pa_plan') if row else None
        if row is None or not marker or marker['run_id']!=run_id:raise ValueError('PA_CANCEL_ORDER_NOT_OWNED')
        if row['source_type']!='AGENT' or row['broker_id']!='paper_cash_equity_v1':raise ValueError('PA_CANCEL_PROTECTED_OR_FOREIGN_ORDER')
        await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','pa-cancel:'+order_id)
        old=await c.fetchrow('select * from pa.order_commands where order_id=$1::uuid',order_id)
        if old:return {'command_id':str(old['command_id']),'order_id':order_id,'state':'REQUESTED'}
        identifier=new_uuid7()
        dispatch=await self.inputs.enqueue_in(c,'pa-workflow',run_id,'pa-order-cancel:'+order_id,{'request_id':run_id,'phase':'ORDER_CONTROL','command_id':identifier})
        await c.execute('''insert into pa.order_commands(command_id,run_id,order_id,dispatch_id,principal_id,initiator)
            values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5,$6)''',identifier,run_id,order_id,dispatch,row['principal_id'],initiator)
        return {'command_id':identifier,'order_id':order_id,'state':'REQUESTED'}

    async def execute_cancel(self,grant):
        repo=self.inputs;identifier=grant['payload']['command_id'];run_id=grant['payload']['request_id']
        async with (await repo.pool()).acquire() as c,c.transaction():
            await repo.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            command=await c.fetchrow('select * from pa.order_commands where command_id=$1::uuid',identifier)
            if command is None or str(command['run_id'])!=run_id or str(grant['aggregate_id'])!=run_id or str(command['dispatch_id'])!=str(grant['dispatch_id']):raise ValueError('PA_CANCEL_COMMAND_SCOPE')
            old=await c.fetchrow('select * from pa.order_command_results where command_id=$1::uuid',identifier)
            if old:checked(old,'receipt','receipt_hash');return True
            run=await repo._run(c,run_id)
            await c.fetchrow('select account_id from trading.accounts where account_id=$1 for update',run['account_id'])
            row=await self.ledger.order(c,str(command['order_id']),lock=True)
            self.ledger.configuration(row)
            marker=decoded(row['execution_context']).get('pa_plan')
            if row['account_id']!=run['account_id'] or row['source_type']!='AGENT' or not marker or marker['run_id']!=run_id:raise ValueError('PA_CANCEL_PROTECTED_OR_FOREIGN_ORDER')
            changed=row['status'] in {'ACCEPTED','PARTIALLY_FILLED'}
            reason='PA_HUMAN_CANCEL' if command['initiator']=='HUMAN' else 'PA_RUN_CANCEL'
            now=await c.fetchval('select clock_timestamp()')
            if changed:await self.ledger._change(c,str(command['order_id']),'CANCELLED','order.cancelled',{'reason':reason,'command_id':identifier},now)
            filled=await c.fetchval('select coalesce(sum(quantity),0) from trading.fills where order_id=$1',command['order_id'])
            receipt={'command_id':identifier,'order_id':str(command['order_id']),'run_id':run_id,'status':'CANCELLED' if changed else row['status'],
                'disposition':'CANCELLED_REMAINDER' if changed else 'ALREADY_TERMINAL','filled_quantity':str(filled),
                'cancelled_quantity':str(row['quantity']-filled) if changed else '0','observed_at':now.isoformat(),'reason':reason}
            await c.execute('insert into pa.order_command_results(command_id,receipt,receipt_hash) values($1::uuid,$2::jsonb,$3)',identifier,json.dumps(receipt),canonical_hash(receipt))
        return True

    async def execute_expiry(self,grant):
        repo=self.inputs;run_id=grant['payload']['request_id'];plan_id=grant['payload']['plan_id']
        async with (await repo.pool()).acquire() as c,c.transaction():
            await repo.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            request=await c.fetchrow('select * from pa.expiry_requests where plan_id=$1::uuid',plan_id)
            if request is None or str(request['dispatch_id'])!=str(grant['dispatch_id']) or str(grant['aggregate_id'])!=run_id:raise ValueError('PA_EXPIRY_COMMAND_SCOPE')
            old=await c.fetchrow('select * from pa.plan_terminations where plan_id=$1::uuid',plan_id)
            if old:checked(old,'receipt','receipt_hash');return True
            run=await repo._run(c,run_id);row,plan=await repo._plan(c,plan_id)
            if str(row['run_id'])!=run_id:raise ValueError('PA_EXPIRY_COMMAND_SCOPE')
            now=await c.fetchval('select clock_timestamp()')
            if now<plan.valid_until:return False
            disposition='SUPERSEDED' if str(run['current_plan_id'])!=plan_id else 'EXPIRED'
            cancelled=[]
            evidence={}
            if disposition=='EXPIRED':
                await c.fetchrow('select account_id from trading.accounts where account_id=$1 for update',run['account_id'])
                orders=await c.fetch('''select o.order_id,o.submitted_at,i.execution_context,i.instrument_id
                    from trading.orders o join trading.order_intents i using(order_intent_id)
                    where i.account_id=$1 and i.source_type='AGENT' and i.source_id=$2 and o.status in ('ACCEPTED','PARTIALLY_FILLED') order by o.order_id for update of o''',run['account_id'],plan_id)
                now=await c.fetchval('select clock_timestamp()')
                for order in orders:
                    status=await close_status(c,order,plan.valid_until,now)
                    if status=='WAITING_CLOSE':
                        # Returning False releases all locks and requests a normal Kafka redelivery.
                        return False
                    evidence[str(order['order_id'])]=status
                for order in orders:
                    reason=TIMEOUT if evidence[str(order['order_id'])]==TIMEOUT else 'PA_PLAN_EXPIRED'
                    await self.ledger._change(c,str(order['order_id']),'CANCELLED','order.cancelled',{'reason':reason,'plan_id':plan_id},now)
                    cancelled.append(str(order['order_id']))
                # A late bar can reach the ledger before this worker restarts.
                # Preserve its terminal reason even if no open remainder exists.
                for late in await c.fetch("""select o.order_id,o.submitted_at,i.execution_context,i.instrument_id,
                            e.payload->>'reason' reason from trading.orders o
                        join trading.order_intents i using(order_intent_id) join trading.order_events e using(order_id)
                        where i.account_id=$1 and i.source_type='AGENT' and i.source_id=$2
                          and o.status='CANCELLED' and e.payload->>'reason' in ($3,'PA_PLAN_EXPIRED_BEFORE_FILL')""",
                        run['account_id'],plan_id,TIMEOUT):
                    evidence[str(late['order_id'])]=(TIMEOUT if late['reason']==TIMEOUT else
                        await close_status(c,late,plan.valid_until,now))
                await c.execute("update pa.runs set state='STOPPED',reason='PA_PLAN_EXPIRED',updated_at=clock_timestamp() where run_id=$1::uuid and state in ('WAITING_APPROVAL','APPROVED')",run_id)
            receipt={'plan_id':plan_id,'run_id':run_id,'disposition':disposition,'cancelled_orders':cancelled,'observed_at':now.isoformat(),'protective_exits_remain_managed':True}
            receipt['close_evidence']=evidence
            await c.execute('insert into pa.plan_terminations(plan_id,receipt,receipt_hash) values($1::uuid,$2::jsonb,$3)',plan_id,json.dumps(receipt),canonical_hash(receipt))
        return True

    async def view(self,run_id):
        repo=self.inputs
        async with (await repo.pool()).acquire() as c,c.transaction(isolation='repeatable_read',readonly=True):
            run=await c.fetchrow('select * from pa.runs where run_id=$1::uuid and tenant_id=$2::uuid',run_id,LOCAL_TENANT_ID)
            if run is None:return {'state':'WAITING_DATA','orders':[],'cancel_commands':[]}
            rows=await c.fetch('''select o.order_id,o.status,o.submitted_at,o.completed_at,o.updated_at,i.source_type,i.source_id,i.quantity,
                coalesce(p.filled_quantity,0) as filled_quantity,coalesce(p.cumulative_commission,0)+coalesce(p.cumulative_tax,0) as fees,
                (select e.payload->>'reason' from trading.order_events e where e.order_id=o.order_id order by sequence desc limit 1) as reason,
                exists(select 1 from pa.order_commands x where x.order_id=o.order_id and not exists(select 1 from pa.order_command_results r where r.command_id=x.command_id)) as cancel_pending
                from trading.orders o join trading.order_intents i using(order_intent_id) left join trading.paper_order_progress p using(order_id)
                where i.account_id=$1 and i.tenant_id=$2::uuid and i.execution_context->'pa_plan'->>'run_id'=$3
                order by o.submitted_at,o.order_id limit 1001''',run['account_id'],LOCAL_TENANT_ID,run_id)
            if len(rows)>1000:raise ValueError('PA_ORDER_VIEW_RESOURCE_LIMIT')
            orders=[dict(r)|{'unfilled_quantity':r['quantity']-r['filled_quantity'],
                'remaining_quantity':r['quantity']-r['filled_quantity'] if r['status'] in {'ACCEPTED','PARTIALLY_FILLED'} else Decimal(0),
                'cancelled_quantity':r['quantity']-r['filled_quantity'] if r['status']=='CANCELLED' else Decimal(0),
                'can_cancel':r['source_type']=='AGENT' and r['status'] in {'ACCEPTED','PARTIALLY_FILLED'} and not r['cancel_pending']} for r in rows]
            commands=await c.fetch('''select x.command_id,x.order_id,x.initiator,x.created_at,r.receipt,r.receipt_hash from pa.order_commands x
                left join pa.order_command_results r using(command_id) where x.run_id=$1::uuid order by x.created_at desc limit 100''',run_id)
            state=run['state'];expired=False
            if run['current_plan_id']:
                _,plan=await repo._plan(c,run['current_plan_id']);expired=plan.valid_until<=await c.fetchval('select clock_timestamp()')
                current=[o for o in orders if o['source_id']==str(run['current_plan_id'])]
                if plan.action=='NO_TRADE':state='NO_TRADE'
                elif current:
                    order=current[-1]
                    state='CANCEL_PENDING' if order['cancel_pending'] and order['status'] in {'ACCEPTED','PARTIALLY_FILLED'} else 'EXPIRY_PENDING' if expired and order['status'] in {'ACCEPTED','PARTIALLY_FILLED'} else order['status']
                    if order['status']=='CANCELLED' and order['reason'] in {'PA_PLAN_EXPIRED','PA_PLAN_EXPIRED_BEFORE_FILL',TIMEOUT}:state='EXPIRED'
                elif expired:state='EXPIRED'
                elif state=='APPROVED':state='EXECUTION_PENDING'
            return {'state':state,'plan_expired':expired,'run_state':run['state'],'orders':orders,
                'cancel_commands':[dict(r)|{'receipt':checked(r,'receipt','receipt_hash') if r['receipt'] is not None else None} for r in commands]}
