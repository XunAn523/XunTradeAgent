"""Prospective bootstrap, reconciled actual sessions and verified CH windows."""
import asyncio
from decimal import Decimal

from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.application.seeded_history import canonical_bar_from_row
from platforms.data_hub.domain.data_use import DataUse,DataUseDeniedError
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.trading_hub.application.paper_order_writer import PaperOrderWriter
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,execution_hash
from platforms.workflow_hub.adapters.research_results import ResearchResults
from platforms.workflow_hub.application.paper_router import BundlePaperRouter
from platforms.workflow_hub.domain.combinations import components
from platforms.workflow_hub.domain.contracts import StageResult
from platforms.workflow_hub.domain.paper_admission import PaperAdmissionDenied
from platforms.workflow_hub.domain.paper_reconciliation import financial_replay,runtime_dates


class BundlePaperRuntime:
    def __init__(self,repository,snapshots,reader=None,writer=None):
        self.repository,self.snapshots=repository,snapshots
        self.owns_writer=writer is None;self.writer=writer or PaperOrderWriter(repository.database_url)
        self.router=BundlePaperRouter(repository,snapshots,reader,self.writer)
        self.results=ResearchResults(repository)

    async def bootstrap(self,context,binding):
        pool=await self.repository.pool()
        if await pool.fetchval('select exists(select 1 from workflow.paper_targets where binding_id=$1)',binding['binding_id']):return
        snapshot,rows=await self.snapshots.read_rows(str(binding['seed_snapshot_id']),DataUse.PAPER)
        await self.snapshots.authorize(str(binding['seed_snapshot_id']),DataUse.FACTOR)
        await self.snapshots.authorize(str(binding['seed_snapshot_id']),DataUse.ORDER_INTENT)
        if snapshot['snapshot_hash']!=binding['seed_snapshot_hash']:raise ValueError('PAPER_BOOTSTRAP_SEED_CHANGED')
        bar=canonical_bar_from_row(rows[-1])
        values=await asyncio.to_thread(components,binding['bundle_body']['combination'],binding['bundle_body']['candidates'],rows)
        async with pool.acquire() as c,c.transaction():
            await self.repository.fence(c,context['_lease']['dispatch_id'],context['_lease']['token'])
            fresh=await self.router.authority(c,binding['binding_id'])
            await self.router.write_target(c,fresh,snapshot,rows,values,bar,origin='BOOTSTRAP_SEED_NOT_RUNTIME_SESSION')

    async def reconcile(self,run_id,*,read_only=False):
        pool=await self.repository.pool()
        async with pool.acquire() as c,c.transaction(isolation='repeatable_read' if read_only else 'read_committed',readonly=read_only):
            identifier=await c.fetchval('select binding_id from workflow.paper_bindings where run_id=$1::uuid',run_id)
            if identifier is None:return None
            initial=await self.router._binding(c,str(identifier))
            if not read_only:
                await resolve_profile(c,initial['provider_id'],'EQUITY')
                await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','workflow-bundle-authority:'+str(initial['bundle_id']))
            binding=await self.router._binding(c,str(identifier),lock=not read_only)
            account=await c.fetchrow('select state,base_currency from trading.accounts where account_id=$1'+(' for update' if not read_only else ''),binding['account_id'])
            if account['state']!='ACTIVE' or account['base_currency']!='CNY':raise ValueError('PAPER_RECONCILIATION_ACCOUNT_INVALID')
            config=ExecutionConfig.model_validate(binding['body']['execution_config'])
            orders=await c.fetch('''select o.order_id,o.broker_id,o.status,o.submitted_at,o.broker_order_id,i.*
                from trading.orders o join trading.order_intents i using(order_intent_id) where i.account_id=$1 limit 10001''',binding['account_id'])
            executions=await c.fetch('select * from workflow.paper_executions where binding_id=$1 order by execution_open limit 10001',identifier)
            by_order={str(row['order_id']):row for row in executions if row['order_id'] is not None}
            if len(by_order)!=sum(row['order_id'] is not None for row in executions) or set(by_order)!={str(row['order_id']) for row in orders}:
                raise ValueError('PAPER_RECONCILIATION_ORDER_AUDIT_MISSING')
            for execution in executions:
                if canonical_hash(decoded(execution['body']))!=execution['body_hash']:raise ValueError('PAPER_RECONCILIATION_EXECUTION_HASH_INVALID')
            for order in orders:
                frozen,context=self.writer.ledger.configuration(dict(order))
                if (order['broker_id']!='workflow_bundle_paper_v1' or frozen!=config
                        or context['workflow_bundle_target']['binding_id']!=str(identifier)
                        or context['workflow_bundle_target']['target_id']!=str(by_order[str(order['order_id'])]['target_id'])
                        or order['status'] not in {'FILLED','CANCELLED'}):raise ValueError('PAPER_RECONCILIATION_ORDER_UNKNOWN')
            fills=await c.fetch('''select f.*,f.quantity as fill_quantity,i.side,i.execution_context_hash,m.trading_session,
                m.bar_hash as execution_fact_hash,x.body as execution_body,x.body_hash as execution_body_hash,x.execution_bar_hash,
                d.receipt as decision,d.receipt_hash as decision_hash from trading.fills f
                join trading.orders o using(order_id) join trading.order_intents i using(order_intent_id)
                left join trading.paper_market_bars m on m.provider_id=$2 and m.instrument_id=f.instrument_id
                    and m.timeframe='1d' and m.open_time=f.execution_bar_open
                left join workflow.paper_executions x on x.binding_id=$3 and x.order_id=o.order_id
                left join trading.paper_execution_decisions d on d.fill_id=f.fill_id where i.account_id=$1
                order by f.execution_bar_open,f.fill_id limit 10001''',binding['account_id'],binding['provider_id'],identifier)
            if any(row['trading_session'] is None or row['instrument_id']!=binding['instrument_id'] or row['currency']!='CNY' for row in fills):
                raise ValueError('PAPER_RECONCILIATION_FILL_SCOPE_INVALID')
            for fill in fills:
                execution=decoded(fill['execution_body']);decision=decoded(fill['decision'])
                if (execution is None or decision is None or canonical_hash(execution)!=fill['execution_body_hash']
                        or execution_hash(decision)!=fill['decision_hash'] or execution['fill_id']!=str(fill['fill_id'])
                        or fill['execution_bar_hash']!=fill['execution_fact_hash'] or decision['bar_hash']!=fill['execution_fact_hash']
                        or decision['execution_context_hash']!=fill['execution_context_hash']
                        or Decimal(decision['quantity'])!=fill['fill_quantity'] or Decimal(decision['fees'])!=fill['fee']):
                    raise ValueError('PAPER_RECONCILIATION_FILL_AUDIT_DIFFERS')
            entries=await c.fetch('select * from trading.cash_ledger_entries where account_id=$1 order by entry_id limit 30001',binding['account_id'])
            if any(row['currency']!='CNY' or (row['entry_type']=='OPENING_BALANCE' and row['reference_id']!=str(binding['account_id'])) for row in entries):
                raise ValueError('PAPER_RECONCILIATION_FUNDING_SCOPE_INVALID')
            balances=await c.fetch('select * from trading.account_balances where account_id=$1',binding['account_id'])
            if len(balances)!=1 or balances[0]['currency']!='CNY':raise ValueError('PAPER_RECONCILIATION_CURRENCY_INVALID')
            positions=await c.fetch('select * from trading.positions where account_id=$1',binding['account_id'])
            lots=await c.fetch('select * from trading.position_lots where account_id=$1 and remaining_quantity>0 limit 10001',binding['account_id'])
            if (len(positions)>1 or any(row['instrument_id']!=binding['instrument_id'] for row in positions)
                    or any(row['instrument_id']!=binding['instrument_id'] or row['side']!='BUY' or row['execution_session'] is None
                        or row['execution_version']!=config.version for row in lots)):raise ValueError('PAPER_RECONCILIATION_LOT_SCOPE_INVALID')
            stored=await c.fetch('''select s.*,m.bar,m.bar_hash as fact_hash,m.trading_session,x.body as execution_body,x.body_hash as execution_body_hash
                from workflow.paper_sessions s
                join workflow.paper_bindings b using(binding_id) left join trading.paper_market_bars m on m.provider_id=b.provider_id
                    and m.instrument_id=b.instrument_id and m.timeframe=b.timeframe and m.open_time=s.open_time
                left join workflow.paper_executions x on x.binding_id=s.binding_id and x.execution_open=s.open_time
                where s.binding_id=$1 order by s.open_time limit 10001''',identifier)
            if max(len(orders),len(executions),len(fills),len(lots),len(stored))>10000 or len(entries)>30000:raise ValueError('PAPER_RECONCILIATION_RESOURCE_LIMIT')
            sessions=[];financial=[]
            for row in stored:
                receipt=decoded(row['receipt']);session={**dict(row),'receipt':receipt}
                if canonical_hash(receipt)!=row['receipt_hash']:raise ValueError('PAPER_SESSION_HASH_INVALID')
                if receipt['execution']['state']!='BLOCKED':
                    bar=decoded(row['bar']) if row['bar'] is not None else None
                    if bar is None or execution_hash(bar)!=row['bar_hash'] or row['fact_hash']!=row['bar_hash']:
                        raise ValueError('PAPER_SESSION_EXACT_FACT_INVALID')
                    execution=decoded(row['execution_body'])
                    if execution is None or canonical_hash(execution)!=row['execution_body_hash'] or execution!=receipt['execution']:
                        raise ValueError('PAPER_SESSION_EXECUTION_AUDIT_DIFFERS')
                    financial.append({'open_time':row['open_time'],'open_price':bar['open'],'close_price':bar['close'],
                        'trading_session':row['trading_session'],'account':receipt['account']})
                sessions.append(session)
            replay=financial_replay(config,fills,entries,financial,cash=balances[0]['available_cash'],
                quantity=sum((row['net_quantity'] for row in positions),Decimal(0)),
                lot_quantity=sum((row['remaining_quantity'] for row in lots),Decimal(0)),reserved_cash=balances[0]['reserved_cash'],
                average_price=positions[0]['average_open_price'] if positions else None,realized_pnl=positions[0]['realized_pnl'] if positions else 0)
            resumed=await c.fetchval("select max(created_at) from workflow.paper_binding_commands where binding_id=$1 and state_changed and action='RESUME'",identifier)
            threshold=max(binding['created_at'],binding['effective_from'],resumed or binding['created_at'])
            calendar=binding['body']['source_proof']['calendar'];now=await c.fetchval('select clock_timestamp()')
            expected=await c.fetch('''select trading_date,open_at,close_at from market.market_calendar_sessions where calendar_id=$1 and calendar_version=$2
                and is_trading_day and open_at>=$3 and close_at<=$4 order by open_at limit 3''',calendar['market_calendar_id'],calendar['version'],threshold,now)
            selected=[row for row in sessions if row['open_time']>=threshold][:3]
            return {'binding':binding,'sessions':sessions,'selected':selected,'expected':expected,'now':now,'financial':replay,'fills':fills,
                'order_count':len(orders),'entry_count':len(entries)}

    async def execute(self,context):
        from apps.workflow_service.bootstrap import paper_enabled
        if not paper_enabled():return StageResult(disposition='WAIT',reason='WORKFLOW_PAPER_DEPLOYMENT_REQUIRED')
        pool=await self.repository.pool()
        identifier=await pool.fetchval('select binding_id from workflow.paper_bindings where run_id=$1::uuid',context['run_id'])
        if identifier is None:return StageResult(disposition='WAIT',reason='QUALIFIED_PAPER_BINDING_REQUIRED')
        try:
            async with pool.acquire() as c,c.transaction():binding=await self.router.authority(c,str(identifier))
            await self.bootstrap(context,binding)
        except PaperAdmissionDenied as error:return StageResult(disposition='WAIT',reason=str(error))
        except DataUseDeniedError:return StageResult(disposition='WAIT',reason='PAPER_SOURCE_USE_DENIED')
        try:report=await self.reconcile(context['run_id'])
        except ValueError:return StageResult(disposition='WAIT',reason='PAPER_FINANCIAL_RECONCILIATION_REQUIRED')
        saved=await self.results.get(context['run_id'],context['generation'],'PAPER_RUNTIME')
        if saved is None:
            reason=runtime_dates(report['binding'],report['expected'],report['selected'],report['now'])
            if reason:return StageResult(disposition='OBSERVE',reason=reason,references={'binding_id':str(identifier)})
            for session in report['selected']:
                projection=await pool.fetchrow('select state,series_counts from core.analytics_projections where projection_id=$1',session['projection_id'])
                if projection is None or projection['state']!='READY':return StageResult(disposition='OBSERVE',reason='PAPER_SESSION_PROJECTION_PENDING')
                points=await self.results.analytics.read_points(str(session['projection_id']),'sessions',0,1)
                if decoded(projection['series_counts'])!={'sessions':1} or points!=[session['receipt']]:raise ValueError('PAPER_SESSION_CH_RECEIPT_DIFFERS')
            selected=report['selected'];nav=[row['receipt']['account'] for row in selected]
            start=selected[0]['open_time'];anchor=next(row for row in report['financial']['points'] if row['open_time']==start.isoformat())
            initial=Decimal(anchor['opening_equity'])
            final=Decimal(nav[-1]['equity']);end=selected[-1]['open_time']
            body={'version':'workflow-paper-runtime-window-v1','binding_id':str(identifier),'bundle_hash':binding['bundle_hash'],
                'scope':'OWNED_SYNTHETIC_PAPER_RUNTIME','clock_evidence':binding['body'].get('clock_evidence','WALL_CLOCK_ONLY'),
                'actual_session_count':len(selected) if binding['body'].get('clock_evidence','WALL_CLOCK_ONLY')=='WALL_CLOCK_ONLY' else 0,
                'observed_session_count':len(selected),
                'start_open':selected[0]['open_time'].isoformat(),'end_close':selected[-1]['close_time'].isoformat(),
                'session_refs':[{'session_id':str(row['session_id']),'receipt_hash':row['receipt_hash'],'projection_id':str(row['projection_id'])} for row in selected],
                'reconciled':True,'feedback_allowed':True,'feedback_scope':'RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT',
                'real_alpha_qualified':False,'live_qualified':False,
                'metrics':{'initial_equity':str(initial),'final_equity':str(final),'net_profit':str(final-initial),
                    'total_fees':str(Decimal(nav[-1]['total_fees'])-Decimal(anchor['fees_before'])),
                    'fill_count':sum(start<=row['execution_bar_open']<=end for row in report['fills']),
                    'marking_policy':'FIRST_SESSION_OPEN_TO_LAST_SESSION_CLOSE'},
                'series':{'sessions':[row['receipt'] for row in selected],
                    'nav':[{'open_time':row['open_time'].isoformat(),**row['receipt']['account']} for row in selected]}}
            saved=await self.results.save(context,'PAPER_RUNTIME',body)
        if saved['projection_state']!='READY':return StageResult(disposition='WAIT',reason='PAPER_RUNTIME_PROJECTION_PENDING')
        verified=await self.results.get(context['run_id'],context['generation'],'PAPER_RUNTIME',include_series=True)
        return StageResult(disposition='ADVANCE',reason='PAPER_WINDOW_RECONCILED',references={
            'binding_id':str(identifier),'runtime_result_id':verified['result_id'],'runtime_result_hash':verified['result_hash']})

    async def close(self):
        await self.results.close()
        if self.owns_writer:await self.writer.close()
