"""Closed-fact execution and next-close targets for fixed synthetic bundles."""
import asyncio
from datetime import datetime
from decimal import Decimal
import json

from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.application.seeded_history import compose_seeded_history
from platforms.data_hub.domain.data_use import DataUse,require_data_use
from platforms.data_hub.domain.instrument import AssetClass
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.analytics import AnalyticsStore
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.trading_hub.application.paper_execution_context import paper_session
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,execution_hash
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce
from platforms.workflow_hub.domain.combinations import components
from platforms.workflow_hub.domain.paper_admission import qualification_for_paper,PaperAdmissionDenied
from platforms.workflow_hub.domain.paper_targets import execution_plan,validate_target,BUNDLE_PAPER_BROKER
from platforms.workflow_hub.domain.role_factors import role_decision
from platforms.workflow_hub.application.paper_controls import execution_control


class BundlePaperRouter:
    def __init__(self,repository,snapshots,reader,writer):
        self.repository,self.snapshots,self.reader,self.writer=repository,snapshots,reader,writer

    async def _now(self,connection):return await connection.fetchval('select clock_timestamp()')

    async def _binding(self,connection,binding_id,*,lock=False):
        row=await connection.fetchrow('''select b.*,s.body as bundle_body,s.bundle_hash,q.passed,q.scope,q.real_alpha_qualified,
            q.live_qualified,q.valid_from,q.valid_to,r.state as workflow_state,r.generation,
              r.stage as workflow_stage,clock_timestamp() as checked_at,exists(select 1 from workflow.bundle_revocations x where x.bundle_id=b.bundle_id) as revoked
            from workflow.paper_bindings b join workflow.strategy_bundles s using(bundle_id)
            join workflow.bundle_qualifications q on q.qualification_id=b.qualification_id and q.run_id=b.run_id and q.bundle_id=b.bundle_id
              join workflow.runs r on r.run_id=b.run_id where b.binding_id=$1::uuid'''+(' for share of b,r,q' if lock else ''),binding_id)
        if row is None:return None
        result=dict(row);result['body']=decoded(row['body']);result['bundle_body']=decoded(row['bundle_body'])
        if (canonical_hash(result['body'])!=row['body_hash'] or canonical_hash(result['bundle_body'])!=row['bundle_hash']
                or result['body']['bundle_hash']!=row['bundle_hash']):raise ValueError('WORKFLOW_PAPER_FIXED_IDENTITY_CHANGED')
        return result

    async def authority(self,connection,binding_id):
        from apps.workflow_service.bootstrap import paper_enabled
        if not paper_enabled():raise PaperAdmissionDenied('WORKFLOW_PAPER_DISABLED')
        initial=await self._binding(connection,binding_id)
        if initial is None:raise ValueError('WORKFLOW_PAPER_BINDING_NOT_FOUND')
        profile=await resolve_profile(connection,initial['provider_id'],'EQUITY')
        for use in (DataUse.FACTOR,DataUse.PAPER,DataUse.ORDER_INTENT):
            require_data_use(initial['provider_id'],use,profile=profile,frozen=initial['body']['source_proof']['data_use'])
        await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','workflow-bundle-authority:'+str(initial['bundle_id']))
        binding=await self._binding(connection,binding_id,lock=True)
        qualification_for_paper(binding,binding['checked_at'])
        if binding['state']!='ACTIVE' or binding['workflow_state'] in {'PAUSED','CANCELLED','FAILED','BUDGET_EXHAUSTED'}:
            raise PaperAdmissionDenied('WORKFLOW_PAPER_BINDING_PAUSED')
        policy=await connection.fetchval("select rules from trading.paper_execution_profiles where account_id=$1 and state='ACTIVE'",binding['account_id'])
        if policy is None or decoded(policy)!=binding['body']['execution_config']:raise ValueError('WORKFLOW_PAPER_EXECUTION_PROFILE_CHANGED')
        await connection.fetchrow('select account_id from trading.accounts where account_id=$1 for update',binding['account_id'])
        return binding

    async def prepare(self,bar):
        pool=await self.repository.pool()
        rows=await pool.fetch('''select binding_id from workflow.paper_bindings where state='ACTIVE' and provider_id=$1
            and instrument_id=$2 and timeframe=$3 and effective_from<$4 order by account_id limit 11''',bar.source.provider_id,bar.instrument_id,bar.timeframe.value,bar.close_time)
        if not rows:return None
        if len(rows)>10:raise ValueError('WORKFLOW_PAPER_BINDING_RESOURCE_LIMIT')
        prepared=[]
        for row in rows:
            async with pool.acquire() as connection:binding=await self._binding(connection,str(row['binding_id']))
            item={'binding_id':str(row['binding_id']),'bar_hash':execution_hash(bar.to_dict())}
            try:qualification_for_paper(binding,binding['checked_at'])
            except PaperAdmissionDenied as error:
                item['failure']=str(error);prepared.append(item);continue
            snapshot,history=await compose_seeded_history(snapshots=self.snapshots,reader=self.reader,pool=pool,
                binding_id=binding['binding_id'],seed_snapshot_id=binding['seed_snapshot_id'],seed_snapshot_hash=binding['seed_snapshot_hash'],
                source_proof=binding['body']['source_proof'],history_limit=binding['body']['policy']['history_limit'],bar=bar,key_prefix='workflow-paper-history')
            item.update(snapshot=snapshot,rows=history)
            try:item['components']=await asyncio.to_thread(components,binding['bundle_body']['combination'],binding['bundle_body']['candidates'],history)
            except (ValueError,ArithmeticError):item['signal_unavailable']='FACTOR_VALUE_UNAVAILABLE'
            prepared.append(item)
        return {'bindings':prepared}

    async def _account(self,connection,binding,bar):
        config=ExecutionConfig.model_validate(binding['body']['execution_config'])
        calendar=binding['body']['source_proof']['calendar']
        context={'version':'paper-execution-context-v1','provider_id':binding['provider_id'],'instrument_id':binding['instrument_id'],
            'timeframe':'1d','calendar_id':calendar['market_calendar_id'],'calendar_version':calendar['version'],
            'calendar_timezone':'Asia/Shanghai','data_use':binding['body']['source_proof']['data_use']}
        session=await paper_session(connection,bar,context)
        account,_,lots=await self.writer.ledger.load_account(connection,binding['account_id'],bar.instrument_id,session,config)
        fees=await connection.fetchval('''select coalesce(sum(f.fee),0) from trading.fills f join trading.orders o using(order_id)
            join trading.order_intents i using(order_intent_id) where i.account_id=$1''',binding['account_id'])
        return config,account,{'cash':str(account.cash),'quantity':str(account.quantity),'available':str(account.available),
            'total_fees':str(fees),'lot_count':len(lots),'equity':str(account.cash+account.quantity*bar.close)}

    async def _match(self,connection,binding,prepared,bar):
        prior=await connection.fetchrow('select * from workflow.paper_executions where binding_id=$1 and execution_open=$2',binding['binding_id'],bar.open_time)
        if prior:
            body=decoded(prior['body'])
            if prior['execution_bar_hash']!=prepared['bar_hash'] or canonical_hash(body)!=prior['body_hash']:raise ValueError('WORKFLOW_EXECUTION_IDENTITY_CONFLICT')
            return body
        if await connection.fetchval('''select exists(select 1 from trading.orders o join trading.order_intents i using(order_intent_id)
            where i.account_id=$1 and o.broker_id=$2 and o.status in ('ACCEPTED','PARTIALLY_FILLED'))''',binding['account_id'],BUNDLE_PAPER_BROKER):
            raise ValueError('WORKFLOW_PENDING_ORDER_RECONCILIATION_REQUIRED')
        target=await connection.fetchrow('''select * from workflow.paper_targets where binding_id=$1 and decision_close<$2
            and accepted_at<$2 and recorded_at<$2 order by decision_open desc limit 1''',binding['binding_id'],bar.open_time)
        config,account,_=await self._account(connection,binding,bar)
        order_id=None;fill=None
        if target:
            calendar=binding['body']['source_proof']['calendar']
            expected=await connection.fetchval('''select open_at from market.market_calendar_sessions where calendar_id=$1 and calendar_version=$2
                and is_trading_day and open_at<$3 order by open_at desc limit 1''',calendar['market_calendar_id'],calendar['version'],bar.open_time)
            permitted,fresh=await execution_control(connection,binding['binding_id'],target,bar.open_time)
            plan=execution_plan(account,bar.to_dict(),dict(target),config,allow_target=expected==target['decision_open'] and fresh) if permitted else {
                'state':'NO_ACTION','reason':'EXECUTION_OPEN_WAS_PAUSED'}
            if plan['state']=='ORDER':
                quote=decoded(target['body'])['quote']
                intent=OrderIntent(bar.instrument_id,AssetClass.EQUITY,OrderSide(plan['side']),OrderType.MARKET,Decimal(plan['quantity']),None,None,None,
                    TimeInForce.DAY,QuoteSnapshot(quote['provider_id'],quote['instrument_id'],bar.timeframe,Decimal(quote['price']),datetime.fromisoformat(quote['observed_at']),quote['source_hash']),
                    'wfa:'+str(target['target_id'])+':'+prepared['bar_hash'])
                request={'workflow_bundle_request':{'binding_id':str(binding['binding_id']),'target_id':str(target['target_id']),
                    'execution_open':bar.open_time.isoformat(),'execution_bar_hash':prepared['bar_hash']}}
                order=await self.writer.accept(connection,intent,account_id=str(binding['account_id']),source_type=plan['source_type'],source_id=str(target['target_id']),
                    frozen=request,correlation_id=prepared.get('correlation_id'))
                order_id=order.order_id
                fill=await self.writer.ledger.fill_order(connection,order_id,bar,previous_close=Decimal(prepared['rows'][-2]['close']))
                fill=fill['receipt']
                if fill is None:raise ValueError('WORKFLOW_EXECUTION_RECEIPT_RECONCILIATION_REQUIRED')
            reason=plan.get('trigger_reason') or plan.get('reason') or 'TARGET_EXECUTED'
        else:reason='NO_PREACCEPTED_TARGET'
        body={'version':'workflow-paper-execution-v1','order_id':order_id,'target_id':str(target['target_id']) if target else None,
            'state':fill['state'] if fill else 'NO_ACTION','reason':reason,'fill_id':fill['fill_id'] if fill else None,
            'filled_quantity':fill['quantity'] if fill else '0','fees':fill['fees'] if fill else '0'}
        await connection.execute('''insert into workflow.paper_executions(execution_id,binding_id,target_id,execution_open,execution_bar_hash,order_id,body,body_hash)
            values($1::uuid,$2,$3,$4,$5,$6::uuid,$7::jsonb,$8)''',new_uuid7(),binding['binding_id'],target['target_id'] if target else None,
            bar.open_time,prepared['bar_hash'],order_id,json.dumps(body),canonical_hash(body))
        return body

    async def write_target(self,connection,binding,snapshot,rows,values,bar,*,origin):
        prior=await connection.fetchrow('select * from workflow.paper_targets where binding_id=$1 and decision_open=$2',binding['binding_id'],bar.open_time)
        if prior:
            if prior['decision_bar_hash']!=execution_hash(bar.to_dict()) or canonical_hash(decoded(prior['body']))!=prior['body_hash']:
                raise ValueError('WORKFLOW_TARGET_DECISION_IDENTITY_CONFLICT')
            return {'state':'RECORDED','target_id':str(prior['target_id'])}
        now=await self._now(connection)
        if now<bar.close_time:return {'state':'NO_TARGET','reason':'DECISION_CLOSE_NOT_VISIBLE_TO_SERVER_CLOCK'}
        calendar=binding['body']['source_proof']['calendar']
        next_open=await connection.fetchval('''select open_at from market.market_calendar_sessions where calendar_id=$1 and calendar_version=$2
            and is_trading_day and open_at>$3 order by open_at limit 1''',calendar['market_calendar_id'],calendar['version'],bar.close_time)
        if next_open is None or next_open<=now:return {'state':'NO_TARGET','reason':'NEXT_OPEN_WINDOW_NOT_AVAILABLE'}
        config,account,balance=await self._account(connection,binding,bar)
        signal=role_decision(rows,len(rows)-1,account,values)
        if signal['state']!='SUCCEEDED':return {'state':'NO_TARGET','reason':'ROLE_SIGNAL_UNAVAILABLE'}
        validate_target(signal['target_exposure'],signal['stop_loss_price'],signal['take_profit_price'],bar.close)
        quote=QuoteSnapshot(bar.source.provider_id,bar.instrument_id,bar.timeframe,bar.close,bar.close_time,execution_hash(bar.to_dict()))
        body={'version':'workflow-paper-target-v1','bundle_hash':binding['bundle_hash'],'snapshot_hash':snapshot['snapshot_hash'],
            'quote':quote.to_dict(),'signal':signal,'actual_account':balance,'origin':origin,'decision_source':'QUANT_STRATEGY',
            'clock_evidence':binding['body'].get('clock_evidence','WALL_CLOCK_ONLY'),'live_qualified':False}
        identifier=new_uuid7()
        await connection.execute('''insert into workflow.paper_targets(target_id,binding_id,snapshot_id,decision_open,decision_close,decision_revision,
            decision_bar_hash,target_exposure,stop_loss_price,take_profit_price,body,body_hash,accepted_at,recorded_at)
            values($1::uuid,$2,$3::uuid,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13,$13)''',identifier,binding['binding_id'],snapshot['snapshot_id'],bar.open_time,
            bar.close_time,bar.revision,quote.source_hash,Decimal(str(signal['target_exposure'])),Decimal(str(signal['stop_loss_price'])),
            Decimal(str(signal['take_profit_price'])),json.dumps(body),canonical_hash(body),now)
        return {'state':'ACCEPTED','target_id':identifier,'target_hash':canonical_hash(body)}

    async def _session(self,connection,binding,prepared,bar,execution,target,account):
        receipt={'version':'workflow-paper-session-v1','binding_id':str(binding['binding_id']),'run_id':str(binding['run_id']),
            'bundle_hash':binding['bundle_hash'],'observed_at':bar.close_time.isoformat(),'open_time':bar.open_time.isoformat(),
            'bar_hash':prepared['bar_hash'],'account':account,'execution':execution,'target':target,'decision_source':'QUANT_STRATEGY',
            'clock_evidence':binding['body'].get('clock_evidence','WALL_CLOCK_ONLY'),'real_alpha_qualified':False,'live_qualified':False,
            'source_event_id':prepared.get('source_event_id'),'correlation_id':prepared.get('correlation_id')}
        receipt['eligible_runtime_session']=(receipt['clock_evidence']=='WALL_CLOCK_ONLY' and bar.open_time>=binding['created_at']
            and target.get('state') in {'ACCEPTED','RECORDED'} and execution['state']!='BLOCKED'
            and execution.get('reason')!='EXECUTION_OPEN_WAS_PAUSED')
        identifier=new_uuid7();checksum=canonical_hash(receipt)
        await connection.execute('''insert into workflow.paper_sessions(session_id,binding_id,open_time,close_time,bar_hash,receipt,receipt_hash)
            values($1::uuid,$2,$3,$4,$5,$6::jsonb,$7)''',identifier,binding['binding_id'],bar.open_time,bar.close_time,prepared['bar_hash'],json.dumps(receipt),checksum)
        projection=await AnalyticsStore.enqueue_ref(connection,'workflow-paper-session',identifier,{'receipt_hash':checksum})
        await connection.execute('update workflow.paper_sessions set projection_id=$2::uuid where session_id=$1::uuid',identifier,projection)
        await self.repository.enqueue_in(connection,'workflow-wake',str(binding['run_id']),'paper-session:'+identifier,{
              'run_id':str(binding['run_id']),'generation':binding['generation'],'stage':binding['workflow_stage'],'projection_id':projection})
        return receipt

    async def route(self,connection,prepared,bar):
        if prepared is None:return None
        if not connection.is_in_transaction():raise ValueError('Workflow Paper routing requires an active transaction')
        results=[];matched=0
        for item in prepared['bindings']:
            item={**item,'source_event_id':prepared.get('source_event_id'),'correlation_id':prepared.get('correlation_id')}
            binding=await self._binding(connection,item['binding_id'])
            prior=await connection.fetchrow('select * from workflow.paper_sessions where binding_id=$1 and open_time=$2',binding['binding_id'],bar.open_time)
            if prior:
                if prior['bar_hash']!=item['bar_hash'] or canonical_hash(decoded(prior['receipt']))!=prior['receipt_hash']:raise ValueError('WORKFLOW_SESSION_IDENTITY_CONFLICT')
                results.append(decoded(prior['receipt']));continue
            try:binding=await self.authority(connection,item['binding_id'])
            except PaperAdmissionDenied as error:
                receipt=await self._session(connection,binding,item,bar,{'state':'BLOCKED','reason':str(error)}, {'state':'NO_TARGET','reason':str(error)},None)
                results.append(receipt);continue
            if item.get('failure'):
                receipt=await self._session(connection,binding,item,bar,{'state':'BLOCKED','reason':item['failure']},{'state':'NO_TARGET','reason':item['failure']},None)
                results.append(receipt);continue
            execution=await self._match(connection,binding,item,bar)
            if item.get('signal_unavailable'):target={'state':'NO_TARGET','reason':item['signal_unavailable']}
            else:target=await self.write_target(connection,binding,item['snapshot'],item['rows'],item['components'],bar,origin='CLOSED_BAR')
            _,_,account=await self._account(connection,binding,bar)
            receipt=await self._session(connection,binding,item,bar,execution,target,account)
            matched+=bool(execution.get('fill_id'));results.append(receipt)
        return {'state':'PROCESSED','sources':{'QUANT_STRATEGY':results},'additional_matched_count':matched}
