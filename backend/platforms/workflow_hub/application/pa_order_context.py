"""PA authority is checked by the shared Paper writer and matcher."""
from datetime import datetime
from decimal import Decimal
from platforms.workflow_hub.application.pa_plans import PAPlans,checked
from platforms.workflow_hub.application.pa_inputs import account_context
from platforms.workflow_hub.application.pa_close_boundary import TIMEOUT, close_status, fill_cutoff
from platforms.workflow_hub.domain.pa_plans import PAPlan,PAAutoPolicy,check_plan
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.trading_hub.application.paper_execution_context import freeze_paper_context
from platforms.trading_hub.domain.execution_contracts import execution_hash
from platforms.workflow_hub.domain.pa_execution_risk import HARD_NOTIONAL,HARD_STOP_RISK,entry_risk

async def risk_limits(c,row,plan):
    notional,loss=HARD_NOTIONAL,HARD_STOP_RISK
    if row['policy_id']:
        stored=await c.fetchrow('select * from pa.auto_policies where policy_id=$1',row['policy_id'])
        policy=PAAutoPolicy.model_validate(checked(stored,'body','policy_hash'))
        notional=min(notional,policy.maximum_notional);loss=min(loss,policy.maximum_loss)
    return {'version':'pa-risk-authority-v1','maximum_notional':str(notional),'maximum_loss':str(loss),'approved_quantity':str(plan.quantity)}

async def lock_policy(c,plan_id):
    policy=await c.fetchval('select policy_id from pa.approvals where plan_id=$1::uuid',plan_id)
    if policy:await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','pa-policy:'+str(policy))

async def authority(c,plan_id):
    row=await c.fetchrow('''select p.*,r.account_id,r.current_plan_id,r.state as run_state,r.account_context,r.account_context_hash,
        r.model_configuration_hash,r.prompt_version,a.approval_id,a.mode,a.policy_id
        from pa.plan_versions p join pa.runs r using(run_id) join pa.approvals a using(plan_id)
        where p.plan_id=$1::uuid and a.plan_hash=p.plan_hash''',plan_id)
    if row is None:raise ValueError('PA_APPROVED_PLAN_REQUIRED')
    if row['policy_id']:
        await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','pa-policy:'+str(row['policy_id']))
    binding=await c.fetchrow('select * from pa.account_bindings where account_id=$1 for share',row['account_id'])
    if binding is None or binding['state']!='ACTIVE':raise ValueError('PA_ACCOUNT_PAUSED')
    if row['current_plan_id']!=row['plan_id'] or row['run_state'] not in {'APPROVED','EXECUTING','OBSERVING'}:raise ValueError('PA_PLAN_NO_LONGER_CURRENT')
    plan=PAPlan.model_validate(checked(row,'body','plan_hash'))
    now=await c.fetchval('select clock_timestamp()')
    if row['policy_id']:
        policy=await c.fetchrow('select * from pa.auto_policies where policy_id=$1',row['policy_id'])
        body=PAAutoPolicy.model_validate(checked(policy,'body','policy_hash'));proof=checked(policy,'qualification','qualification_hash')
        if (await c.fetchval('select exists(select 1 from pa.policy_revocations where policy_id=$1)',row['policy_id'])
                or body.valid_until<=now or body.model_configuration_hash!=row['model_configuration_hash'] or body.prompt_version!=row['prompt_version']
                or body.instrument_id!=plan.instrument_id or plan.action not in body.actions or row['origin']!='PA_ORIGINAL'
                or proof.get('passed') is not True or proof.get('scope')!='SYNTHETIC_PAPER_ONLY' or proof.get('live_qualified') is not False):raise ValueError('PA_AUTO_AUTHORITY_REVOKED_OR_EXPIRED')
    if binding['instrument_id']!=plan.instrument_id or binding['provider_id']!='parquet_replay':raise ValueError('PA_ACCOUNT_SCOPE_CHANGED')
    return row,plan

async def freeze_pa_order(c,intent,*,account_id,source_type,source_id,request):
    frozen=await freeze_paper_context(c,account_id,intent)
    row,plan=await authority(c,request['plan_id'])
    if source_type!='AGENT' or source_id!=str(row['plan_id']) or str(row['account_id'])!=account_id:raise ValueError('PA_ORDER_AUTHORITY_SCOPE')
    if row['run_state']!='APPROVED':raise ValueError('PA_ORDER_ALREADY_SUBMITTED')
    current=await account_context(c,account_id,plan.instrument_id);check_plan(plan,current,await c.fetchval('select clock_timestamp()'))
    expected={'side':'BUY' if plan.action=='ENTER_LONG' else 'SELL','order_type':plan.order_type,'quantity':plan.quantity,
        'limit_price':plan.limit_price,'stop_loss_price':plan.stop_loss_price,'take_profit_price':plan.take_profit_price}
    if (plan.action not in {'ENTER_LONG','REDUCE_LONG','EXIT_LONG'} or intent.instrument_id!=plan.instrument_id
            or any((getattr(intent,k).value if k in {'side','order_type'} else getattr(intent,k))!=v for k,v in expected.items())
            or intent.client_order_id!='pa-plan:'+str(row['plan_id']) or intent.time_in_force.value!='GTC'
            or intent.quote.price!=plan.reference_price or intent.quote.provider_id!='parquet_replay'):
        raise ValueError('PA_ORDER_DIFFERS_FROM_APPROVED_PLAN')
    frozen['context']['pa_plan']={'version':'pa-approved-order-v1','run_id':str(row['run_id']),'plan_id':str(row['plan_id']),
        'plan_hash':row['plan_hash'],'approval_id':str(row['approval_id']),'mode':row['mode']}
    frozen['context']['pa_plan']['risk_authority']=await risk_limits(c,row,plan)
    frozen['context_hash']=execution_hash(frozen['context'])
    return frozen

async def fill_denial(c,row,bar):
    marker=decoded(row['execution_context']).get('pa_plan')
    if not marker or row['source_type']=='PROTECTION':return None
    try:approved,plan=await authority(c,marker['plan_id'])
    except ValueError as error:return str(error)
    if (approved['plan_hash']!=marker['plan_hash'] or str(approved['approval_id'])!=marker['approval_id']
            or row['source_id']!=marker['plan_id']):raise ValueError('PA_FILL_AUTHORITY_HASH_CHANGED')
    now=await c.fetchval('select clock_timestamp()')
    cutoff=fill_cutoff(bar,plan.valid_until,now)
    if cutoff=='PA_PLAN_EXPIRED_BEFORE_FILL' and bar.open_time>=plan.valid_until:
        # A worker restart may expose tomorrow's bar before the expiry job.
        # Never consume it as a substitute for a missing final session.
        if await close_status(c,row,plan.valid_until,now)==TIMEOUT:
            return TIMEOUT
    if cutoff:return cutoff
    if plan.action=='ENTER_LONG':
        if bar.open<=plan.stop_loss_price:return 'PA_ENTRY_ALREADY_BELOW_STOP'
        if plan.order_type=='MARKET' and abs(bar.open/plan.reference_price-1)>Decimal('.005'):return 'PA_ENTRY_PRICE_DRIFT_RECONFIRM'
    return None

async def check_fill_risk(c,row,price,progress,filled,config):
    marker=decoded(row['execution_context']).get('pa_plan')
    if not marker or row['source_type']!='AGENT' or row['side']!='BUY':return None
    approved,plan=await authority(c,marker['plan_id'])
    if plan.action!='ENTER_LONG' or row['quantity']!=plan.quantity or row['stop_loss_price']!=plan.stop_loss_price:raise ValueError('PA_FILL_RISK_PLAN_CHANGED')
    limits=await risk_limits(c,approved,plan)
    # Old accepted orders inherit the immutable approval's stricter limits;
    # their frozen execution context is never rewritten by this upgrade.
    if marker.get('risk_authority') is not None and marker['risk_authority']!=limits:raise ValueError('PA_FILL_RISK_AUTHORITY_CHANGED')
    return entry_risk(quantity=plan.quantity,filled_quantity=filled,price=price,stop=plan.stop_loss_price,progress=progress,config=config,
        maximum_notional=limits['maximum_notional'],maximum_loss=limits['maximum_loss'])
