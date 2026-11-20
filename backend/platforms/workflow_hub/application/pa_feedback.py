"""Reconcile shared financial truth; feedback proposes review, never rewrites policy."""
import json
from decimal import Decimal
from uuid import uuid5,NAMESPACE_URL
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.paper_reconciliation import financial_replay
from platforms.workflow_hub.application.pa_inputs import account_context,wire
from platforms.workflow_hub.application.pa_plans import checked
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,execution_hash

class PAFeedback:
    def __init__(self,inputs,analytics,ledger):self.inputs,self.analytics,self.ledger=inputs,analytics,ledger

    async def collect(self,run_id,grant=None,*,read_only=False):
        repo=self.inputs
        if (read_only and grant is not None) or (not read_only and grant is None):raise ValueError('PA_RECONCILIATION_MODE')
        async with (await repo.pool()).acquire() as c,c.transaction(isolation='repeatable_read' if read_only else 'read_committed',readonly=read_only):
            if read_only:
                run=await c.fetchrow('select * from pa.runs where run_id=$1::uuid and tenant_id=$2::uuid',run_id,LOCAL_TENANT_ID)
                if run is None:raise ValueError('PA_RUN_NOT_FOUND')
            else:
                await repo.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
                run=await repo._run(c,run_id)
            request=checked(run,'request','request_hash')
            ctx=await account_context(c,str(run['account_id']),request['instrument_id'],lock=not read_only)
            rules=await c.fetchval("select rules from trading.paper_execution_profiles where account_id=$1 and state='ACTIVE'",run['account_id'])
            config=ExecutionConfig.model_validate(decoded(rules))
            orders=await c.fetch('''select o.order_id,o.broker_id,o.status,o.submitted_at,o.broker_order_id,i.* from trading.orders o
                join trading.order_intents i using(order_intent_id) where i.account_id=$1 order by o.order_id limit 10001''',run['account_id'])
            for order in orders:
                self.ledger.configuration(dict(order))
                marker=decoded(order['execution_context']).get('pa_plan')
                if not marker:raise ValueError('PA_RECONCILIATION_UNOWNED_ORDER')
                plan=await c.fetchrow('''select p.plan_hash,a.approval_id from pa.plan_versions p join pa.approvals a on a.plan_id=p.plan_id
                    join pa.runs r on r.run_id=p.run_id where p.plan_id=$1::uuid and r.account_id=$2''',marker['plan_id'],run['account_id'])
                if plan is None or plan['plan_hash']!=marker['plan_hash'] or str(plan['approval_id'])!=marker['approval_id']:raise ValueError('PA_RECONCILIATION_PLAN_AUTHORITY')
            fills=await c.fetch('''select f.*,f.quantity as fill_quantity,i.side,i.execution_context_hash,
                d.receipt as decision,d.receipt_hash as decision_hash,d.bar_hash,s.trading_date as trading_session
                from trading.fills f join trading.orders o using(order_id) join trading.order_intents i using(order_intent_id)
                left join trading.paper_execution_decisions d using(fill_id)
                left join market.market_calendar_sessions s on s.calendar_id=i.execution_context->>'calendar_id'
                    and s.calendar_version=i.execution_context->>'calendar_version' and s.open_at=f.execution_bar_open and s.is_trading_day
                where i.account_id=$1 order by f.execution_bar_open,f.fill_id limit 10001''',run['account_id'])
            for fill in fills:
                decision=decoded(fill['decision'])
                if (not decision or fill['trading_session'] is None or fill['currency']!='CNY' or fill['instrument_id']!=request['instrument_id']
                        or execution_hash(decision)!=fill['decision_hash'] or decision['bar_hash']!=fill['bar_hash']
                        or decision['execution_context_hash']!=fill['execution_context_hash'] or decision['fill_id']!=str(fill['fill_id'])
                        or Decimal(decision['quantity'])!=fill['fill_quantity'] or Decimal(decision['fees'])!=fill['fee']):raise ValueError('PA_RECONCILIATION_FILL_AUDIT')
            entries=await c.fetch('select * from trading.cash_ledger_entries where account_id=$1 order by entry_id limit 30001',run['account_id'])
            lots=await c.fetch('select * from trading.position_lots where account_id=$1 and remaining_quantity>0 limit 10001',run['account_id'])
            positions=await c.fetch('select * from trading.positions where account_id=$1',run['account_id'])
            if max(len(orders),len(fills),len(lots))>10000 or len(entries)>30000:raise ValueError('PA_RECONCILIATION_RESOURCE_LIMIT')
            if (len(positions)>1 or any(p['instrument_id']!=request['instrument_id'] for p in positions)
                    or any(l['instrument_id']!=request['instrument_id'] or l['side']!='BUY' or l['execution_version']!=config.version for l in lots)
                    or any(e['currency']!='CNY' for e in entries)):raise ValueError('PA_RECONCILIATION_SCOPE')
            replay=financial_replay(config,fills,entries,[],cash=ctx['available_cash'],quantity=ctx['quantity'],
                lot_quantity=sum((l['remaining_quantity'] for l in lots),Decimal(0)),reserved_cash=Decimal(ctx['reserved_cash']),
                average_price=positions[0]['average_open_price'] if positions else None,realized_pnl=positions[0]['realized_pnl'] if positions else 0)
            plans=await c.fetch('''select p.plan_id,p.revision,p.origin,p.plan_hash,a.mode from pa.plan_versions p
                left join pa.approvals a using(plan_id) where p.run_id=$1 order by p.revision''',run['run_id'])
            own=[o for o in orders if decoded(o['execution_context'])['pa_plan']['run_id']==run_id]
            now=await c.fetchval('select clock_timestamp()')
            return wire({'version':'pa-reconciliation-v1','run_id':run_id,'account_id':str(run['account_id']),'observed_at':now.isoformat(),
                'financial_scope':'ENTIRE_DEDICATED_ACCOUNT','financial':replay,'account_context':ctx,'plans':[dict(p) for p in plans],
                'orders':[{'order_id':str(o['order_id']),'status':o['status'],'source_type':o['source_type'],'source_id':o['source_id']} for o in own],
                'feedback':{'status':'DESCRIPTIVE_ONLY','next_action':'REVIEW_MANUAL_EDITS' if any(p['origin']=='HUMAN_EDIT' for p in plans) else 'REVIEW_PA_DIAGNOSIS',
                    'automatic_prompt_change':False,'automatic_risk_change':False,'minimum_closed_trades_qualified':False},
                'data_label':'模拟数据 · 自有合成行情','clock_evidence':'OBSERVED_RECONCILIATION_NOT_ELAPSED_SESSION','actual_runtime_sessions':0,
                'live_qualified':False,'real_alpha_qualified':False})

    async def execute(self,grant):
        repo=self.inputs;run_id=grant['payload']['request_id'];cause=grant['payload']['cause_key']
        if str(grant['aggregate_id'])!=run_id:raise ValueError('PA_RECONCILIATION_DISPATCH_SCOPE')
        pool=await repo.pool();row=await pool.fetchrow('select * from pa.reconciliations where run_id=$1::uuid and cause_key=$2',run_id,cause)
        if row is None:
            body=await self.collect(run_id,grant);identifier=str(uuid5(NAMESPACE_URL,'pa-reconcile:'+run_id+':'+cause))
            projection=await self.analytics.observe('pa-analysis',identifier,{'series':{'reconciliations':[body]}})
            async with pool.acquire() as c,c.transaction():
                await repo.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
                await c.execute('''insert into pa.reconciliations(reconciliation_id,run_id,cause_key,body,body_hash,projection_id)
                    values($1::uuid,$2::uuid,$3,$4::jsonb,$5,$6::uuid) on conflict(run_id,cause_key) do nothing''',identifier,run_id,cause,json.dumps(body),canonical_hash(body),projection)
            row=await pool.fetchrow('select * from pa.reconciliations where run_id=$1::uuid and cause_key=$2',run_id,cause)
        body=checked(row,'body','body_hash')
        if not await pool.fetchval("select state='READY' from core.analytics_projections where projection_id=$1",row['projection_id']):return False
        points=await self.analytics.read_points(str(row['projection_id']),'reconciliations',0,1)
        if points!=[body]:raise ValueError('PA_RECONCILIATION_CH_DIFFERS')
        async with pool.acquire() as c,c.transaction():
            await repo.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            # Late audit messages retain evidence without reviving paused/cancelled runs.
            await c.execute("update pa.runs set state='OBSERVING',reason='PA_RECONCILED_DESCRIPTIVE_FEEDBACK',updated_at=clock_timestamp() where run_id=$1::uuid and state='EXECUTING'",run_id)
        return True
