"""Approved, immutable execution inputs for the first Paper cash-equity model."""
import json
import re
from decimal import Decimal

from platforms.data_hub.application.data_policy import resolve_profile,profile_proof
from platforms.data_hub.domain.data_use import DataUse,require_data_use
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.errors import TradingOrderValidationError
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,PAPER_ORDER_POLICY,execution_hash


def decoded(value):
    return json.loads(value) if isinstance(value,str) else value


async def freeze_paper_context(connection,account_id,intent,*,order_policy=PAPER_ORDER_POLICY):
    """Resolve source policy before any account lock, matching the consumer order."""
    if (not re.fullmatch(r'EQUITY:CN\.SSE:(600|601|603|605)\d{3}',intent.instrument_id)
            or intent.quote.timeframe.value!='1d' or intent.quote.instrument_id!=intent.instrument_id):
        raise TradingOrderValidationError('Paper cash-equity model requires a normal SSE main-board daily scope')
    profile=await resolve_profile(connection,intent.quote.provider_id,'EQUITY')
    for use in (DataUse.ORDER_INTENT,DataUse.PAPER):
        require_data_use(intent.quote.provider_id,use,profile=profile)
    if profile['adjustment_policy']!='RAW':
        raise TradingOrderValidationError('Paper execution requires RAW source prices')
    policy=await connection.fetchrow("""select p.revision,p.rules from trading.paper_execution_profiles p
        join trading.accounts a using(account_id) where p.account_id=$1::uuid and a.tenant_id=$2::uuid and p.state='ACTIVE'""",
        account_id,LOCAL_TENANT_ID)
    if policy is None:
        raise TradingOrderValidationError('Paper account requires an explicitly registered execution profile')
    configuration=decoded(policy['rules'])
    config=ExecutionConfig.model_validate(configuration)
    if (order_policy not in {PAPER_ORDER_POLICY,'day-orders-sized-to-participation-v1'}
            or set(configuration)!=set(ExecutionConfig.model_fields) or configuration!=config.model_dump(mode='json')
            or config.market!='CN_MAIN_BOARD_DAILY' or config.order_policy!=order_policy):
        raise TradingOrderValidationError('Paper profile must contain the complete supported frozen policy')
    spec=await connection.fetchrow("""select * from market.instrument_trading_specs where instrument_id=$1
        and effective_from<=clock_timestamp() and (effective_to is null or effective_to>clock_timestamp())
        order by effective_from desc,spec_version desc limit 1""",intent.instrument_id)
    if (spec is None or spec['quantity_unit']!='SHARE' or spec['quantity_increment']!=100 or spec['min_quantity']!=100
            or spec['price_increment']!=Decimal('.01') or spec['contract_multiplier']!=1 or not spec['market_calendar_version']):
        raise TradingOrderValidationError('Paper requires matching verified quantity, price and calendar specifications')
    calendar=await connection.fetchrow("""select * from market.market_calendars where calendar_id=$1 and version=$2
        and effective_from<=clock_timestamp() and (effective_to is null or effective_to>clock_timestamp())""",
        spec['market_calendar_id'],spec['market_calendar_version'])
    if calendar is None or calendar['timezone']!='Asia/Shanghai':
        raise TradingOrderValidationError('Paper requires an explicitly registered Shanghai trading calendar')
    context={'version':'paper-execution-context-v1','provider_id':intent.quote.provider_id,
        'instrument_id':intent.instrument_id,'timeframe':'1d','calendar_id':calendar['calendar_id'],
        'calendar_version':calendar['version'],'calendar_timezone':calendar['timezone'],
        'spec_version':spec['spec_version'],'data_use':profile_proof(profile),
        'units':{'price_currency':'CNY','price_basis':'LAST','volume_unit':'SHARE','adjustment':'RAW'}}
    return {'revision':policy['revision'],'configuration':configuration,'configuration_hash':execution_hash(configuration),
        'context':context,'context_hash':execution_hash(context)}


async def bind_paper_scope(connection,account_id,frozen):
    """Caller owns the account lock. A scope change needs explicit reconciliation."""
    context=frozen['context']
    await connection.execute("""insert into trading.paper_execution_scopes(account_id,instrument_id,provider_id,
        timeframe,calendar_id,calendar_version) values($1::uuid,$2,$3,$4,$5,$6) on conflict do nothing""",
        account_id,context['instrument_id'],context['provider_id'],context['timeframe'],context['calendar_id'],context['calendar_version'])
    scope=await connection.fetchrow('select * from trading.paper_execution_scopes where account_id=$1::uuid and instrument_id=$2',account_id,context['instrument_id'])
    if any(scope[key]!=context[key] for key in ('provider_id','timeframe','calendar_id','calendar_version')):
        raise TradingOrderValidationError('Paper instrument scope is already bound to a different source or calendar')


async def paper_session(connection,bar,context):
    if (context.get('version')!='paper-execution-context-v1' or context.get('calendar_timezone')!='Asia/Shanghai'
            or (context['provider_id'],context['instrument_id'],context['timeframe'])!=(bar.source.provider_id,bar.instrument_id,bar.timeframe.value)
            or bar.is_closed is not True or bar.quality_status.value!='AVAILABLE'
            or type(bar.revision) is not int or bar.revision<1 or bar.open_time.tzinfo is None or bar.close_time.tzinfo is None
            or bar.close_time<=bar.open_time
            or (bar.price_currency,bar.price_basis,bar.volume_unit)!=('CNY','LAST','SHARE')):
        raise ValueError('PAPER_FACT_SCOPE_OR_UNITS_MISMATCH')
    profile=await resolve_profile(connection,bar.source.provider_id,'EQUITY')
    require_data_use(bar.source.provider_id,DataUse.PAPER,profile=profile,frozen=context['data_use'])
    if profile['adjustment_policy']!='RAW':
        raise ValueError('PAPER_CURRENT_ADJUSTMENT_MISMATCH')
    current=await connection.fetchval('select clock_timestamp()')
    if bar.close_time>current:
        raise ValueError('PAPER_FACT_NOT_CLOSED_YET')
    sessions=await connection.fetch("""select trading_date from market.market_calendar_sessions
        where calendar_id=$1 and calendar_version=$2 and is_trading_day and open_at=$3 and close_at=$4""",
        context['calendar_id'],context['calendar_version'],bar.open_time,bar.close_time)
    if len(sessions)!=1:
        raise ValueError('PAPER_VERIFIED_SESSION_REQUIRED')
    return sessions[0]['trading_date'].isoformat()
