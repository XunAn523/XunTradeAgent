"""Prepare immutable history before locks, then atomically route a fixed revision."""
import asyncio
import os
from datetime import datetime,timedelta
from decimal import Decimal
import json

from platforms.data_hub.application.data_policy import resolve_profile,profile_proof
from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar,BarSource
from platforms.data_hub.domain.data_use import DataUse,require_data_use,DataUseDeniedError
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.quality import QualityStatus
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
from platforms.factor_hub.domain.registered_evaluation import evaluate_formula
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.errors import TradingOrderValidationError
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.strategy_hub.domain.evaluator import evaluate_definition
from platforms.shared.adapters.indicator_cache import configured_indicator_cache
from platforms.strategy_hub.domain.factor_references import factor_references
from platforms.trading_hub.application.paper_execution_context import decoded,freeze_paper_context,paper_session
from platforms.trading_hub.application.paper_strategy_bindings import PaperBindingConflict
from platforms.trading_hub.domain.execution import FeeProgress
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,execution_hash,PAPER_STORAGE_BROKER_ID
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce
from platforms.trading_hub.domain.target_order import PendingOrder,target_order


class PaperHistoryNotReady(RuntimeError):pass


def history_bar(row):
    return CanonicalMarketBar(instrument_id=row['instrument_id'],timeframe=CanonicalTimeframe(row['timeframe']),
        open_time=datetime.fromisoformat(row['open_time']),close_time=datetime.fromisoformat(row['close_time']),
        **{name:Decimal(row[name]) for name in ('open','high','low','close')},
        volume=Decimal(row['volume']) if row['volume'] is not None else None,
        turnover=Decimal(row['turnover']) if row['turnover'] is not None else None,
        price_currency=row['price_currency'],price_basis=row['price_basis'],volume_unit=row['volume_unit'],
        is_closed=row['is_closed'],source=BarSource(**row['source']),revision=row['revision'],quality_status=QualityStatus(row['quality_status']),
        derived_from_timeframe=CanonicalTimeframe(row['derived_from_timeframe']) if row['derived_from_timeframe'] else None)


class PaperStrategyRouter:
    def __init__(self,*,bindings,snapshots,factor_library,reader,writer):
        self.bindings,self.snapshots,self.library,self.reader,self.writer=bindings,snapshots,factor_library,reader,writer

    async def prepare(self,bar):
        if not self.bindings.enabled:return None
        rows=await (await self.bindings.pool()).fetch("""select b.* from strategy.paper_execution_bindings b
            join strategy.strategies s using(strategy_id) where b.tenant_id=$1::uuid and s.tenant_id=$1::uuid
            and b.state='ACTIVE' and s.state='ACTIVE' and b.provider_id=$2 and b.instrument_id=$3 and b.timeframe=$4
            and b.effective_from<$5 order by b.binding_id limit 2""",LOCAL_TENANT_ID,bar.source.provider_id,bar.instrument_id,bar.timeframe.value,bar.close_time)
        if not rows:return None
        if len(rows)>1:raise ValueError('PAPER_ACTIVE_BINDING_BUDGET_EXCEEDED')
        binding=dict(rows[0]);prepared={'binding':binding,'bar_hash':execution_hash(bar.to_dict())}
        try:
            await self._prepare_history(prepared,bar)
            strategy=await self.bindings.authoring.get(str(binding['strategy_id']))
            revision=next((item for item in strategy['revisions'] if item['revision']==binding['strategy_revision']),None) if strategy else None
            if (not revision or revision['state']!='PUBLISHED' or revision['revision_hash']!=binding['revision_hash']
                    or execution_hash(revision['canonical_definition'])!=binding['definition_hash']):
                raise PaperBindingConflict('Published strategy identity changed')
            definition=revision['canonical_definition'];factors={};fingerprints={}
            frozen=decoded(binding['factor_proofs'])
            references=factor_references(definition)
            if set(references)!=set(frozen):raise PaperBindingConflict('Fixed factor evidence changed')
            for alias,reference in sorted(references.items()):
                row,proof=await self.library.load_reference(reference['factor_id'],reference['revision'])
                if proof!=frozen[alias]:raise PaperBindingConflict('Fixed factor proof changed')
                values=await asyncio.to_thread(evaluate_formula,decoded(row['execution_definition']),prepared['rows'])
                factors[alias]=list(values.values)
                fingerprints[alias]=execution_hash(self.library._json(row))
            prepared.update(definition=definition,factors=factors,factor_fingerprints=fingerprints)
        except (DataUseDeniedError,MiningConflict,PaperBindingConflict,ValueError) as error:
            prepared['failure']={'state':'BLOCKED','reason':'SOURCE_USE_DENIED' if isinstance(error,DataUseDeniedError) else 'PREPARATION_INPUT_REJECTED',
                'error_class':type(error).__name__}
        return prepared

    async def _prepare_history(self,prepared,bar):
        binding=prepared['binding']
        seed,seed_rows=await self.snapshots.read_rows(str(binding['seed_snapshot_id']),DataUse.PAPER)
        await self.snapshots.authorize(str(binding['seed_snapshot_id']),DataUse.FACTOR)
        if seed['snapshot_hash']!=binding['seed_snapshot_hash']:raise ValueError('PAPER_SEED_IDENTITY_CHANGED')
        seed_bars=tuple(history_bar(row) for row in seed_rows)
        if len(seed_bars)>=binding['history_limit']:raise ValueError('PAPER_HISTORY_REFRESH_REQUIRED')
        if seed_bars[-1].close_time>=bar.close_time:raise ValueError('PAPER_SEED_EXTENDS_AFTER_DECISION')
        history=await self.reader.read_closed_bars(provider_id=bar.source.provider_id,instrument_id=bar.instrument_id,timeframe=bar.timeframe.value,
            start_at=seed_bars[-1].open_time+timedelta(microseconds=1),end_at=bar.open_time,limit=binding['history_limit']-len(seed_bars)+1)
        if not history.bars or history.bars[-1].to_dict()!=bar.to_dict():raise PaperHistoryNotReady('Exact decision history is not yet visible')
        bars=seed_bars+history.bars
        if len(bars)>binding['history_limit']:raise ValueError('PAPER_HISTORY_REFRESH_REQUIRED')
        original=decoded(binding['source_proof'])
        if any(row.source!=seed_bars[0].source or row.quality_status!=QualityStatus.AVAILABLE for row in bars):
            raise ValueError('PAPER_HISTORY_SOURCE_VERSION_OR_QUALITY_CHANGED')
        calendar=original['calendar']
        sessions=await (await self.bindings.pool()).fetch("""select open_at,close_at from market.market_calendar_sessions
            where calendar_id=$1 and calendar_version=$2 and is_trading_day and open_at>=$3 and open_at<=$4 order by open_at limit 10001""",
            calendar['market_calendar_id'],calendar['version'],bars[0].open_time,bar.open_time)
        if [(row['open_at'],row['close_at']) for row in sessions]!=[(row.open_time,row.close_time) for row in bars]:
            raise PaperHistoryNotReady('Registered decision history is incomplete')
        request=SnapshotRequest(bar.source.provider_id,bar.instrument_id,bar.timeframe,min_bars=1,max_bars=binding['history_limit'],
            start_at=bars[0].open_time,end_at=bar.open_time)
        frozen=HistoryRead(bars,{row.open_time.isoformat():row.revision for row in bars},{'AVAILABLE':len(bars)},'PAPER_SEED_AND_EXACT_FACTS')
        key='paper-history:'+execution_hash({'binding_id':str(binding['binding_id']),'seed':binding['seed_snapshot_hash'],'bar':prepared['bar_hash']})
        snapshot=await self.snapshots.create(request,idempotency_key=key,frozen_history=frozen)
        snapshot,rows=await self.snapshots.read_rows(snapshot['snapshot_id'],DataUse.PAPER)
        if rows[-1]!=bar.to_dict():raise ValueError('PAPER_FROZEN_DECISION_CHANGED')
        prepared.update(snapshot=snapshot,rows=rows)

    async def route(self,connection,prepared,bar):
        if prepared is None:return None
        if not connection.is_in_transaction():raise ValueError('Paper routing requires an active transaction')
        profile=await resolve_profile(connection,bar.source.provider_id,'EQUITY')
        require_data_use(bar.source.provider_id,DataUse.PAPER,profile=profile)
        binding=prepared['binding'];account_id=str(binding['account_id'])
        await connection.fetchrow('select account_id from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid for update',account_id,LOCAL_TENANT_ID)
        current=await connection.fetchrow('select * from strategy.paper_execution_bindings where binding_id=$1::uuid and tenant_id=$2::uuid for update',str(binding['binding_id']),LOCAL_TENANT_ID)
        if not current or current['state']!='ACTIVE' or current['effective_from']>=bar.close_time or not self.bindings.enabled:return None
        if await connection.fetchval('select state from strategy.strategies where strategy_id=$1::uuid and tenant_id=$2::uuid for share',str(binding['strategy_id']),LOCAL_TENANT_ID)!='ACTIVE':return None
        prior=await connection.fetchrow('select * from strategy.paper_signal_runs where binding_id=$1::uuid and open_time=$2',str(binding['binding_id']),bar.open_time)
        if prior:
            if prior['bar_revision']!=bar.revision or prior['bar_hash']!=prepared['bar_hash']:raise ValueError('PAPER_SIGNAL_BAR_IDENTITY_CONFLICT')
            return self.public(prior)
        snapshot=prepared.get('snapshot');snapshot_id=snapshot['snapshot_id'] if snapshot else str(binding['seed_snapshot_id'])
        input_={'binding_id':str(binding['binding_id']),'strategy_id':str(binding['strategy_id']),'strategy_revision':binding['strategy_revision'],
            'revision_hash':binding['revision_hash'],'definition_hash':binding['definition_hash'],'snapshot_id':snapshot_id,
            'snapshot_hash':snapshot['snapshot_hash'] if snapshot else binding['seed_snapshot_hash'],'decision_bar':bar.to_dict(),
            'factor_proofs':decoded(binding['factor_proofs']),'source_event_id':prepared.get('source_event_id'),
            'correlation_id':prepared.get('correlation_id')}
        result=prepared.get('failure')
        signal_id=new_uuid7();order_id=None
        if result is None:
            try:
                async with connection.transaction():
                    route_input=json.loads(json.dumps(input_))
                    result,order_id=await self._dispatch(connection,prepared,current,bar,route_input,signal_id)
                input_=route_input
            except (DataUseDeniedError,PaperBindingConflict,TradingOrderValidationError,ValueError) as error:
                result={'state':'BLOCKED','reason':'ROUTE_INPUT_REJECTED','error_class':type(error).__name__}
        result={**result,'order_id':order_id,'channel':'PAPER','protocol_version':'paper-fixed-strategy-v1'}
        row=await connection.fetchrow("""insert into strategy.paper_signal_runs(signal_id,tenant_id,binding_id,strategy_id,strategy_revision,
            dataset_snapshot_id,provider_id,instrument_id,timeframe,open_time,bar_revision,bar_hash,input_hash,result_hash,input_json,result_json,state,order_id)
            values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5,$6::uuid,$7,$8,$9,$10,$11,$12,$13,$14,$15::jsonb,$16::jsonb,$17,$18::uuid) returning *""",
            signal_id,LOCAL_TENANT_ID,str(binding['binding_id']),str(binding['strategy_id']),binding['strategy_revision'],snapshot_id,bar.source.provider_id,
            bar.instrument_id,bar.timeframe.value,bar.open_time,bar.revision,prepared['bar_hash'],execution_hash(input_),execution_hash(result),json.dumps(input_),json.dumps(result),result['state'],order_id)
        await self.writer.outbox.append(EventEnvelope.create('strategy.paper.signal.v1',{'signal_id':signal_id,'binding_id':str(binding['binding_id']),
            'strategy_id':str(binding['strategy_id']),'revision':binding['strategy_revision'],'snapshot_id':snapshot_id,'state':result['state'],
            'input_hash':row['input_hash'],'result_hash':row['result_hash'],'order_id':order_id},dedup_key=signal_id,tenant_id=LOCAL_TENANT_ID,
            causation_id=prepared.get('source_event_id'),correlation_id=prepared.get('correlation_id')),
            aggregate_type='paper_signal',aggregate_id=signal_id,connection=connection)
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            from platforms.shared.adapters.analytics import AnalyticsStore
            await AnalyticsStore.enqueue_ref(connection,'signal',signal_id,{'source':'paper','result_hash':row['result_hash']})
        return self.public(row)

    async def _dispatch(self,connection,prepared,binding,bar,input_,signal_id):
        account_id=str(binding['account_id']);definition=prepared['definition']
        current=await connection.fetchrow("""select s.state,r.state as revision_state,r.canonical_definition,r.revision_hash
            from strategy.strategies s join strategy.user_strategy_revisions r using(strategy_id)
            where s.tenant_id=$1::uuid and s.strategy_id=$2::uuid and r.revision=$3 for share of s,r""",LOCAL_TENANT_ID,str(binding['strategy_id']),binding['strategy_revision'])
        if (not current or current['state']!='ACTIVE' or current['revision_state']!='PUBLISHED' or current['revision_hash']!=binding['revision_hash']
                or execution_hash(decoded(current['canonical_definition']))!=binding['definition_hash'] or execution_hash(definition)!=binding['definition_hash']):
            raise PaperBindingConflict('Strategy no longer permits this fixed execution')
        route=await connection.fetchval("""select exists(select 1 from strategy.user_strategy_execution_bindings b join trading.broker_connections c using(connection_id)
            join trading.account_bindings a using(connection_id) where b.binding_id=$1::uuid and b.state='VALID' and b.channel='PAPER'
            and b.connection_id='paper_local' and b.account_binding_id='paper_default' and a.account_binding_id=b.account_binding_id
            and a.state='ENABLED' and a.account_ref='local-paper' and c.state='ENABLED' and c.execution_mode='PAPER' and c.broker_id='paper_simulator')""",str(binding['route_binding_id']))
        if not route:raise PaperBindingConflict('The current Paper route is unavailable')
        if any(binding[key]!=prepared['binding'][key] for key in ('revision_hash','definition_hash','seed_snapshot_hash','account_id','provider_id','instrument_id')):
            raise PaperBindingConflict('Prepared binding identity changed')
        for snapshot_id in {str(binding['seed_snapshot_id']),prepared['snapshot']['snapshot_id']}:
            state=await connection.fetchval('select state from market.dataset_snapshots where snapshot_id=$1::uuid for share',snapshot_id)
            if state!='READY':raise PaperBindingConflict('A fixed input snapshot is no longer available')
        profile=await resolve_profile(connection,bar.source.provider_id,'EQUITY')
        for use in (DataUse.FACTOR,DataUse.PAPER,DataUse.ORDER_INTENT):
            require_data_use(bar.source.provider_id,use,profile=profile,frozen=prepared['snapshot']['provenance']['data_use'])
        for alias,reference in sorted(factor_references(definition).items()):
            current_factor=await self.library._revision(reference['factor_id'],reference['revision'],connection=connection)
            if execution_hash(self.library._json(current_factor))!=prepared['factor_fingerprints'][alias]:
                raise PaperBindingConflict('Prepared factor identity changed')
        quote=QuoteSnapshot(bar.source.provider_id,bar.instrument_id,bar.timeframe,bar.close,bar.close_time,prepared['bar_hash'])
        probe=OrderIntent(bar.instrument_id,AssetClass.EQUITY,
            OrderSide.BUY,OrderType.MARKET,Decimal(100),None,None,None,TimeInForce.DAY,quote)
        context=await freeze_paper_context(connection,account_id,probe)
        await self.bindings.account_ready(connection,{'probe':probe,'quote':quote,'proof':prepared['snapshot']['provenance'],'rows':prepared['rows']},context)
        session=await paper_session(connection,bar,context['context'])
        configuration=ExecutionConfig.model_validate(context['configuration'])
        account,_,_=await self.writer.ledger.load_account(connection,account_id,bar.instrument_id,session,configuration)
        pending=await self.pending(connection,account_id)
        input_.update(position={'cash':str(account.cash),'quantity':str(account.quantity),'available':str(account.available)},pending_orders=pending[1],
            data_use=profile_proof(profile),factor_context={alias:values[-1] for alias,values in prepared['factors'].items()})
        signal=await asyncio.to_thread(evaluate_definition,definition,prepared['rows'],quantity=float(account.quantity),cash=float(account.cash),factor_values=prepared['factors'],vector_store=configured_indicator_cache(prepared['rows']))
        own=()
        if signal.get('state')=='SUCCEEDED' and signal.get('rules',{}).get('exit_long'):
            own=await connection.fetch("""select o.order_id from trading.orders o join trading.order_intents i using(order_intent_id)
                join strategy.paper_signal_runs s on i.source_id=s.signal_id::text where s.binding_id=$1::uuid and i.source_type='STRATEGY'
                and i.side='BUY' and o.status in ('ACCEPTED','PARTIALLY_FILLED') order by o.order_id""",str(binding['binding_id']))
            if own:
                # An unfilled entry is still exposure that an explicit exit rule
                # must cancel; keep ctx.position equal to actual filled inventory.
                signal={**signal,'action':'EXIT_LONG','target_exposure':0.0,'stop_loss_price':None,'take_profit_price':None,
                    'routing_reason':'EXIT_RULE_CANCELS_PENDING_ENTRY'}
        # Cancel this binding's conflicting ordinary residuals before a new target.
        if signal.get('state')=='SUCCEEDED' and signal.get('action')=='EXIT_LONG':
            for order in own:
                await self.writer.ledger._change(connection,str(order['order_id']),'CANCELLED','order.cancelled',{'reason':'STRATEGY_EXIT_TARGET'},await connection.fetchval('select clock_timestamp()'))
            pending=await self.pending(connection,account_id)
            input_['cancelled_entry_orders']=[str(order['order_id']) for order in own]
            input_['pending_after_target_cancellation']=pending[1]
        plan=target_order(signal,account,pending[0],bar.close,configuration)
        result={**signal,'plan':plan}
        if signal['state']!='SUCCEEDED' or plan['state']!='ORDER':return result,None
        side=OrderSide(plan['side'])
        intent=OrderIntent(bar.instrument_id,probe.asset_class,side,OrderType(definition['order_template']['order_type']),Decimal(plan['quantity']),
            Decimal(str(signal['limit_price'])) if signal.get('limit_price') is not None else None,
            Decimal(str(signal['stop_loss_price'])) if side==OrderSide.BUY and signal.get('stop_loss_price') is not None else None,
            Decimal(str(signal['take_profit_price'])) if side==OrderSide.BUY and signal.get('take_profit_price') is not None else None,
            TimeInForce(definition['order_template']['time_in_force']),quote,'strategy:'+execution_hash({'binding':str(binding['binding_id']),'bar':prepared['bar_hash']}))
        order=await self.writer.accept(connection,intent,account_id=account_id,source_type='STRATEGY',source_id=signal_id,
            correlation_id=prepared.get('correlation_id'))
        return result,order.order_id

    async def pending(self,connection,account_id):
        rows=await connection.fetch("""select o.order_id from trading.orders o join trading.order_intents i using(order_intent_id)
            where i.account_id=$1::uuid and i.tenant_id=$2::uuid and o.status in ('ACCEPTED','PARTIALLY_FILLED') order by o.order_id limit 101""",account_id,LOCAL_TENANT_ID)
        if len(rows)>100:raise ValueError('PAPER_PENDING_ORDER_BUDGET')
        result=[];evidence=[]
        for item in rows:
            row=await self.writer.ledger.order(connection,str(item['order_id']),lock=True)
            configuration,_=self.writer.ledger.configuration(row)
            progress=await connection.fetchrow('select * from trading.paper_order_progress where order_id=$1::uuid',str(item['order_id']))
            filled=progress['filled_quantity'] if progress else Decimal(0)
            fees=FeeProgress(progress['cumulative_notional'],progress['cumulative_commission'],progress['cumulative_tax'],row['side']) if progress else FeeProgress()
            remaining=row['quantity']-filled
            result.append(PendingOrder(row['side'],remaining,configuration,fees,row['limit_price']))
            evidence.append({'order_id':str(item['order_id']),'side':row['side'],'remaining':str(remaining),'execution_config_hash':row['execution_config_hash'],
                'source_type':row['source_type'],'source_id':row['source_id']})
        return tuple(result),evidence

    @staticmethod
    def public(row):
        return {'signal_id':str(row['signal_id']),'state':row['state'],'order_id':str(row['order_id']) if row['order_id'] else None,
            'input_hash':row['input_hash'],'result_hash':row['result_hash'],'result':decoded(row['result_json'])}
