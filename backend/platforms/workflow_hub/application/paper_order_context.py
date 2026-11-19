"""Validate a previously accepted workflow target before materializing Paper fills."""
from datetime import datetime
from decimal import Decimal

from platforms.data_hub.domain.data_use import DataUse,require_data_use
from platforms.data_hub.application.data_policy import resolve_profile
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.trading_hub.application.paper_execution_context import freeze_paper_context,paper_session
from platforms.data_hub.application.seeded_history import canonical_bar_from_row
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,execution_hash
from platforms.workflow_hub.domain.paper_admission import qualification_for_paper
from platforms.workflow_hub.domain.paper_targets import BUNDLE_PAPER_BROKER,execution_plan,validate_target
from platforms.workflow_hub.application.paper_controls import execution_control


async def scheduled_proof(connection,*,account_id,target_id,binding_id,execution_open,bar_hash):
    row=await connection.fetchrow('''select b.*,q.passed,q.scope,q.real_alpha_qualified,q.live_qualified,q.valid_from,q.valid_to,
        r.state as workflow_state,clock_timestamp() as checked_at,
        exists(select 1 from workflow.bundle_revocations x where x.bundle_id=b.bundle_id) as revoked
        from workflow.paper_bindings b join workflow.bundle_qualifications q using(qualification_id,run_id,bundle_id)
        join workflow.runs r using(run_id) where b.binding_id=$1::uuid and b.account_id=$2::uuid''',binding_id,account_id)
    if row is None or row['state']!='ACTIVE' or row['workflow_state'] in {'PAUSED','CANCELLED','FAILED','BUDGET_EXHAUSTED'}:
        raise ValueError('WORKFLOW_PAPER_BINDING_NOT_ACTIVE')
    await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','workflow-bundle-authority:'+str(row['bundle_id']))
    states=await connection.fetchrow('''select b.state,r.state as workflow_state from workflow.paper_bindings b
        join workflow.runs r using(run_id) where b.binding_id=$1::uuid for share of b,r''',binding_id)
    if states['state']!='ACTIVE' or states['workflow_state'] in {'PAUSED','CANCELLED','FAILED','BUDGET_EXHAUSTED'}:
        raise ValueError('WORKFLOW_PAPER_BINDING_NOT_ACTIVE')
    # Re-read qualification after the authority lock, never use a stale positive.
    current=await connection.fetchrow('''select q.*,clock_timestamp() as checked_at,
        exists(select 1 from workflow.bundle_revocations x where x.bundle_id=q.bundle_id) as revoked
        from workflow.bundle_qualifications q where qualification_id=$1''',row['qualification_id'])
    qualification_for_paper(dict(current),current['checked_at'])
    binding=decoded(row['body'])
    if canonical_hash(binding)!=row['body_hash']:raise ValueError('WORKFLOW_PAPER_BINDING_HASH_INVALID')
    target=await connection.fetchrow('select * from workflow.paper_targets where target_id=$1::uuid and binding_id=$2::uuid',target_id,binding_id)
    if target is None:raise ValueError('WORKFLOW_ACCEPTED_TARGET_REQUIRED')
    target_body=decoded(target['body'])
    if canonical_hash(target_body)!=target['body_hash'] or target_body['bundle_hash']!=binding['bundle_hash']:
        raise ValueError('WORKFLOW_TARGET_HASH_INVALID')
    opened=datetime.fromisoformat(execution_open) if isinstance(execution_open,str) else execution_open
    if (opened.tzinfo is None or not target['accepted_at']<opened or not target['recorded_at']<opened or not target['decision_close']<opened
            or target['accepted_at']<row['effective_from'] or target['accepted_at']<current['valid_from']
            or target['accepted_at']>=current['valid_to']):raise ValueError('WORKFLOW_TARGET_NOT_ACCEPTED_BEFORE_EXECUTION')
    permitted,_=await execution_control(connection,row['binding_id'],target,opened)
    if not permitted:raise ValueError('WORKFLOW_EXECUTION_OPEN_WAS_PAUSED')
    fact=await connection.fetchrow('''select * from trading.paper_market_bars where provider_id=$1 and instrument_id=$2
        and timeframe=$3 and open_time=$4''',row['provider_id'],row['instrument_id'],row['timeframe'],opened)
    if fact is None or fact['bar_hash']!=bar_hash or fact['close_time']>current['checked_at']:
        raise ValueError('WORKFLOW_EXACT_CLOSED_EXECUTION_FACT_REQUIRED')
    bar=canonical_bar_from_row(decoded(fact['bar']))
    if (execution_hash(bar.to_dict())!=bar_hash or not bar.is_closed or bar.quality_status.value!='AVAILABLE'
            or binding['source_proof']['source_versions']!=[bar.to_dict()['source']]):
        raise ValueError('WORKFLOW_EXECUTION_FACT_HASH_OR_SOURCE_INVALID')
    snapshot=await connection.fetchrow('select snapshot_hash,state,end_at,provenance from market.dataset_snapshots where snapshot_id=$1',target['snapshot_id'])
    if (snapshot is None or snapshot['state']!='READY' or snapshot['end_at']!=target['decision_close']
            or snapshot['snapshot_hash']!=target_body['snapshot_hash']):raise ValueError('WORKFLOW_DECISION_SNAPSHOT_CHANGED')
    profile=await resolve_profile(connection,row['provider_id'],'EQUITY')
    for use in (DataUse.FACTOR,DataUse.PAPER,DataUse.ORDER_INTENT):
        require_data_use(row['provider_id'],use,profile=profile,frozen=decoded(snapshot['provenance'])['data_use'])
    quote=target_body['quote']
    validate_target(target['target_exposure'],target['stop_loss_price'],target['take_profit_price'],quote['price'])
    if (quote['source_hash']!=target['decision_bar_hash'] or quote['observed_at']!=target['decision_close'].isoformat()
            or quote['instrument_id']!=row['instrument_id'] or quote['provider_id']!=row['provider_id']):
        raise ValueError('WORKFLOW_TARGET_QUOTE_INVALID')
    return dict(row),dict(target),target_body,bar


async def freeze_bundle_order(connection,intent,*,account_id,source_type,source_id,request,ledger,verify_quantity=False):
    from apps.workflow_service.bootstrap import paper_enabled
    if not paper_enabled():raise ValueError('WORKFLOW_PAPER_DISABLED')
    if source_type not in {'QUANT_STRATEGY','PROTECTION'} or source_id!=request['target_id']:
        raise ValueError('WORKFLOW_SCHEDULED_SOURCE_INVALID')
    profile=await resolve_profile(connection,intent.quote.provider_id,'EQUITY')
    for use in (DataUse.PAPER,DataUse.ORDER_INTENT,DataUse.FACTOR):require_data_use(intent.quote.provider_id,use,profile=profile)
    binding,target,body,bar=await scheduled_proof(connection,account_id=account_id,target_id=source_id,
        binding_id=request['binding_id'],execution_open=request['execution_open'],bar_hash=request['execution_bar_hash'])
    frozen=await freeze_paper_context(connection,account_id,intent,order_policy='day-orders-sized-to-participation-v1')
    if frozen['configuration']!=decoded(binding['body'])['execution_config']:
        raise ValueError('WORKFLOW_EXECUTION_PROFILE_CHANGED')
    if (intent.quote.to_dict()!=body['quote'] or intent.time_in_force.value!='DAY' or intent.order_type.value!='MARKET'
            or any(value is not None for value in (intent.limit_price,intent.stop_loss_price,intent.take_profit_price))):
        raise ValueError('WORKFLOW_ORDER_DOES_NOT_MATCH_TARGET')
    session=await paper_session(connection,bar,frozen['context'])
    previous_open=await connection.fetchval('''select open_at from market.market_calendar_sessions where calendar_id=$1
        and calendar_version=$2 and is_trading_day and trading_date<$3::date order by trading_date desc,session_no desc limit 1''',
        frozen['context']['calendar_id'],frozen['context']['calendar_version'],datetime.fromisoformat(session).date())
    _,fresh=await execution_control(connection,binding['binding_id'],target,bar.open_time)
    allow_target=previous_open==target['decision_open'] and fresh
    config=ExecutionConfig.model_validate(frozen['configuration'])
    if verify_quantity:
        account,_,_=await ledger.load_account(connection,account_id,bar.instrument_id,session,config)
        plan=execution_plan(account,bar.to_dict(),target,config,allow_target=allow_target)
        if (plan['state']!='ORDER' or plan['source_type']!=source_type or plan['side']!=intent.side.value
                or Decimal(plan['quantity'])!=intent.quantity):raise ValueError('WORKFLOW_ORDER_QUANTITY_OR_PROTECTION_MISMATCH')
    marker={'version':'workflow-paper-target-v1','binding_id':request['binding_id'],'target_id':source_id,
        'target_hash':target['body_hash'],'execution_open':bar.open_time.isoformat(),'execution_bar_hash':request['execution_bar_hash'],
        'allow_target':allow_target,'source_type':source_type}
    frozen['context']['workflow_bundle_target']=marker
    if source_type=='PROTECTION':frozen['context']['protection']={'mode':'BUNDLE_AGGREGATE','target_id':source_id}
    frozen['context_hash']=execution_hash(frozen['context'])
    frozen['storage_broker']=BUNDLE_PAPER_BROKER
    return frozen


async def validate_bundle_fill(connection,row,bar,account,config):
    from apps.workflow_service.bootstrap import paper_enabled
    if not paper_enabled():raise ValueError('WORKFLOW_PAPER_DISABLED')
    context=decoded(row['execution_context']);marker=context['workflow_bundle_target']
    if marker['execution_open']!=bar.open_time.isoformat() or marker['execution_bar_hash']!=execution_hash(bar.to_dict()):
        raise ValueError('WORKFLOW_FILL_EXECUTION_SCOPE_CHANGED')
    binding,target,_,exact=await scheduled_proof(connection,account_id=str(row['account_id']),target_id=row['source_id'],
        binding_id=marker['binding_id'],execution_open=bar.open_time,bar_hash=execution_hash(bar.to_dict()))
    if exact.to_dict()!=bar.to_dict() or target['body_hash']!=marker['target_hash']:
        raise ValueError('WORKFLOW_FILL_TARGET_OR_FACT_CHANGED')
    _,fresh=await execution_control(connection,binding['binding_id'],target,bar.open_time)
    if marker['allow_target'] and not fresh:raise ValueError('WORKFLOW_FILL_TARGET_CONTROL_CHANGED')
    plan=execution_plan(account,bar.to_dict(),target,config,allow_target=marker['allow_target'])
    if (plan['state']!='ORDER' or plan['source_type']!=row['source_type'] or plan['side']!=row['side']
            or Decimal(plan['quantity'])!=row['quantity']):raise ValueError('WORKFLOW_FILL_PLAN_CHANGED')
    return plan
