"""Paper-only PA workflow commands; grants and AUTO qualification remain operator-owned."""
from uuid import UUID
from pydantic import BaseModel,ConfigDict,Field
from fastapi import APIRouter,Depends,Header,HTTPException,Request,Query
from platforms.workflow_hub.application.pa_inputs import PAStart
from platforms.workflow_hub.domain.pa_plans import PAPlan
from platforms.workflow_hub.application.pa_accounts import provision
from platforms.workflow_hub.application.pa_controls import PAControls
from platforms.workflow_hub.application.pa_orders import PAOrders
from platforms.workflow_hub.application.pa_management import PAManagement,LinkRequest,ExtensionRequest,PolicyRequest
from platforms.workflow_hub.application.pa_plans import checked
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID

router=APIRouter(prefix='/v1/pa-workflows',tags=['pa-workflows'])
def repository(request:Request):
    value=getattr(request.app.state,'pa_inputs',None)
    if value is None:raise HTTPException(status_code=409,detail='PA_WORKFLOW_DISABLED')
    return value
def conflict(error):
    # These errors are fixed contracts, never raw provider/SQL exception text.
    value=str(error)
    import re
    return HTTPException(status_code=409,detail=value if re.fullmatch('PA_[A-Z0-9_]+',value) else 'PA_COMMAND_REJECTED')
class AccountRequest(BaseModel):
    model_config=ConfigDict(extra='forbid')
    instrument_id:str=Field(pattern=r'^EQUITY:CN\.SSE:(600519|600036)$')
class ApprovalRequest(BaseModel):
    model_config=ConfigDict(extra='forbid')
    plan_hash:str=Field(pattern='^[0-9a-f]{64}$')
class RevokeRequest(BaseModel):
    model_config=ConfigDict(extra='forbid')
    reason:str=Field(min_length=3,max_length=500)

@router.get('/capabilities')
async def capabilities(request:Request):
    active=getattr(request.app.state,'pa_inputs',None) is not None
    return {'enabled':active,'environment':'PAPER','data_label':'模拟数据 · 自有合成行情','live_supported':False,
        'approval_modes':['HUMAN_CONFIRMED','AUTO'],'auto_policy_creation':'OPERATOR_QUALIFIED_ONLY','model_budget':'SHARED_ORIGINAL_AUTHORITY_REQUIRED'}

@router.get('/accounts')
async def accounts(repo=Depends(repository)):
    rows=await (await repo.pool()).fetch('''select b.*,a.account_label,v.available_cash,v.reserved_cash from pa.account_bindings b
        join trading.accounts a using(account_id) join trading.account_balances v using(account_id)
        where b.tenant_id=$1::uuid and v.currency='CNY' order by b.created_at limit 10''',LOCAL_TENANT_ID)
    policies=await (await repo.pool()).fetch('''select p.policy_id,p.account_id,p.body,p.policy_hash,p.qualification_hash,
        (select count(*) from pa.approvals a where a.policy_id=p.policy_id) as used from pa.auto_policies p
        join pa.account_bindings b using(account_id) where b.tenant_id=$1::uuid and not exists(select 1 from pa.policy_revocations x where x.policy_id=p.policy_id)
        and (p.body->>'valid_until')::timestamptz>clock_timestamp()
        and (select count(*) from pa.approvals a where a.policy_id=p.policy_id)<(p.body->>'maximum_plans')::int
        order by p.created_at desc limit 80''',LOCAL_TENANT_ID)
    return {'items':[dict(r) for r in rows],'policies':[dict(p)|{'body':checked(p,'body','policy_hash')} for p in policies]}

@router.post('/accounts',status_code=201)
async def create_account(payload:AccountRequest,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    try:return {'account_id':await provision(repo,payload.instrument_id,key)}
    except ValueError as error:raise conflict(error) from error

@router.get('')
async def list_runs(limit:int=Query(20,ge=1,le=100),repo=Depends(repository)):
    rows=await (await repo.pool()).fetch('''select d.request_id,d.account_id,d.request,d.created_at,coalesce(r.state,d.state) as state,
        coalesce(r.reason,d.reason) as reason from pa.data_requests d left join pa.runs r on r.run_id=d.request_id
        where d.tenant_id=$1::uuid order by d.created_at desc limit $2''',LOCAL_TENANT_ID,limit)
    return {'items':[dict(r)|{'request':decoded(r['request'])} for r in rows]}

@router.post('',status_code=202)
async def create(payload:PAStart,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    from apps.pa_service.bootstrap import model_metadata
    try:return {'request':await repo.create_request(payload,key,model_metadata())}
    except ValueError as error:raise conflict(error) from error

@router.get('/management')
async def management(run_id:UUID|None=None,repo=Depends(repository)):
    return await PAManagement(repo).snapshot(str(run_id) if run_id else None)

@router.post('/management/model-links',status_code=202)
async def request_link(payload:LinkRequest,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    try:return {'request':await PAManagement(repo).create('LINK_MODEL',payload,key)}
    except ValueError as error:raise conflict(error) from error

@router.post('/management/activity-extensions',status_code=202)
async def request_extension(payload:ExtensionRequest,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    try:return {'request':await PAManagement(repo).create('EXTEND_PA_ACTIVITIES',payload,key)}
    except ValueError as error:raise conflict(error) from error

@router.post('/management/auto-policies',status_code=202)
async def request_policy(payload:PolicyRequest,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    from apps.pa_service.bootstrap import model_metadata
    try:return {'request':await PAManagement(repo).create('AUTO_POLICY',payload,key,model_metadata())}
    except ValueError as error:raise conflict(error) from error

@router.post('/policies/{policy_id}/revoke')
async def revoke_policy(policy_id:UUID,payload:RevokeRequest,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    try:return {'command':await PAManagement(repo).revoke(str(policy_id),key,payload.reason)}
    except ValueError as error:raise conflict(error) from error

@router.get('/{identifier}')
async def detail(identifier:UUID,repo=Depends(repository)):
    pool=await repo.pool();parent=await pool.fetchrow('select * from pa.data_requests where request_id=$1 and tenant_id=$2::uuid',identifier,LOCAL_TENANT_ID)
    if parent is None:raise HTTPException(status_code=404,detail='PA_REQUEST_NOT_FOUND')
    run=await repo.get(str(identifier))
    plans=await pool.fetch('select * from pa.plan_versions where run_id=$1 order by revision',identifier)
    approvals=await pool.fetch('select * from pa.approvals where run_id=$1 order by created_at',identifier)
    stages=await pool.fetch('''select s.stage,s.metadata,s.metadata_hash,p.state as projection_state from pa.stage_results s
        join core.analytics_projections p using(projection_id) where run_id=$1 order by s.created_at''',identifier)
    calls=await pool.fetch('select stage,origin,state,cost_upper_cny,reservation_cny,error_code,created_at,completed_at from pa.model_calls where run_id=$1 order by created_at',identifier)
    receipts=await pool.fetch('''select e.* from pa.executions e join pa.plan_versions p using(plan_id) where p.run_id=$1 order by e.created_at''',identifier)
    reports=await pool.fetch('''select r.*,p.state as projection_state from pa.reconciliations r join core.analytics_projections p using(projection_id)
        where run_id=$1 order by r.created_at desc limit 10''',identifier)
    tasks=await pool.fetch('''select kind,state,delivery_count from core.dispatch_tasks
        where kind='pa-workflow' and aggregate_id=$1 order by created_at desc limit 20''',str(identifier))
    return {'request':dict(parent)|{'request':checked(parent,'request','request_hash')},'run':run,
        'lifecycle':await PAOrders(repo).view(str(identifier)),
        'range_delivery':await repo.ranges.get(str(parent['range_delivery_id'])) if parent['range_delivery_id'] else None,
        'plans':[dict(p)|{'body':checked(p,'body','plan_hash')} for p in plans],'approvals':[dict(a) for a in approvals],
        'stages':[dict(s)|{'metadata':checked(s,'metadata','metadata_hash')} for s in stages],'model_calls':[dict(c) for c in calls],
        'executions':[dict(e)|{'receipt':checked(e,'receipt','receipt_hash')} for e in receipts],
        'reconciliations':[dict(r)|{'body':checked(r,'body','body_hash')} for r in reports],'tasks':[dict(t) for t in tasks]}

@router.post('/{identifier}/approve')
async def approve(identifier:UUID,payload:ApprovalRequest,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    try:return {'approval':await repo.approve(str(identifier),payload.plan_hash,key)}
    except ValueError as error:raise conflict(error) from error

@router.post('/{identifier}/orders/{order_id}/cancel',status_code=202)
async def cancel_order(identifier:UUID,order_id:UUID,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    from platforms.workflow_hub.application.pa_orders import PAOrders
    try:return {'command':await PAOrders(repo).request_cancel(str(identifier),str(order_id),key)}
    except ValueError as error:raise conflict(error) from error

@router.post('/{identifier}/edit')
async def edit(identifier:UUID,payload:PAPlan,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    try:return {'plan':await repo.edit(str(identifier),payload,key)}
    except ValueError as error:raise conflict(error) from error

@router.post('/{identifier}/controls/{action}')
async def control(identifier:UUID,action:str,key:str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    try:return {'command':await PAControls(repo).execute(str(identifier),action.upper(),key)}
    except ValueError as error:raise conflict(error) from error
