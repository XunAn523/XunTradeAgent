"""Reviewed authority in real PG/HTTP/Kafka; no paid transport is invoked."""
import asyncio,json
from datetime import timedelta
from decimal import Decimal
import httpx,pytest
from fastapi import FastAPI
from platforms.workflow_hub.application.pa_management import PAManagement,ExtensionRequest,LinkRequest,PolicyRequest
from platforms.workflow_hub.application.pa_model_budget import PAModelBudget
from platforms.workflow_hub.application.model_proposals import ProposalService
from platforms.workflow_hub.domain.model_proposals import PRICE_POLICY
from platforms.shared.kernel.ids import new_uuid7
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from apps.api.src.routers.pa_workflows import router
from tests.workflow_support import FixtureProposalProvider
from tests.integration.test_pa_execution import execution_case,controlled_accept
from tests.integration.test_pa_order_lifecycle import deliver
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery

AUTH='CONTROLLED_ORIGINAL_GRANT_NOT_A_PROVIDER_KEY'
MODEL={'origin':'DETERMINISTIC_FIXTURE','provider_id':'controlled-fixture','configuration_hash':'f'*64,'prompt_version':'pa-controlled-v1'}
async def setup(f):
    await ProposalService(f.repo,None,FixtureProposalProvider()).authorize(f.run['run_id'],AUTH,10)
    grant=await f.pool.fetchrow('select * from workflow.model_grants')
    return PAManagement(f.pa),str(grant['grant_id']),dict(grant)

def proof(f,until):
    return {'version':'pa-auto-qualification-v1','scope':'SYNTHETIC_PAPER_ONLY','passed':True,'live_qualified':False,
        'account_id':f.account,'model_configuration_hash':'f'*64,'prompt_version':'pa-controlled-v1','valid_until':until.isoformat(),
        'artifacts':[{'name':'EXPLICIT_CONTROLLED_OPERATOR_COMPONENT_PREREQUISITE.xml','sha256':'e'*64,'tests':4,'failed':0,'skipped':0}]}

async def policy(f,manager,grant_id,until=None):
    until=until or await f.pool.fetchval("select clock_timestamp()+interval '1 hour'")
    request=PolicyRequest(grant_id=grant_id,account_id=f.account,actions=('ENTER_LONG','EXIT_LONG'),maximum_notional='100000',maximum_loss='2000',maximum_plans=2,valid_until=until,reason='受控技术政策审批')
    proposed=await manager.create('AUTO_POLICY',request,'create-controlled-policy',MODEL)
    approved=await manager.review(proposed['request_id'],'APPROVED',AUTH,'受控本机审核通过',qualification=proof(f,until),current_model=MODEL)
    return approved['policy_id']

async def test_pa_extension_is_proposal_until_review_and_original_budget_is_immutable(execution_case):
    f=execution_case;manager,grant_id,before=await setup(f)
    request=ExtensionRequest(grant_id=grant_id,base_revision=0,additional_activities=1,reason='请求一个额外 PA 活动')
    proposed=await manager.create('EXTEND_PA_ACTIVITIES',request,'request-one-extra-activity')
    assert proposed==await manager.create('EXTEND_PA_ACTIVITIES',request,'request-one-extra-activity')
    assert proposed==await manager.create('EXTEND_PA_ACTIVITIES',request,'another-identical-proposal')
    assert await f.pool.fetchval('select pa.activity_limit($1::uuid)',grant_id)==3
    with pytest.raises(ValueError,match='ORIGINAL_MODEL_AUTHORITY'):await manager.review(proposed['request_id'],'APPROVED','WRONG_KEY','无效的审核凭据')
    assert await f.pool.fetchval('select count(*) from pa.management_decisions')==0
    results=await asyncio.gather(*(manager.review(proposed['request_id'],'APPROVED',AUTH,'原授权内追加活动') for _ in range(3)))
    assert all(r==results[0] for r in results)
    assert await f.pool.fetchval('select count(*) from pa.activity_extensions')==1
    assert await f.pool.fetchval('select pa.activity_limit($1::uuid)',grant_id)==4
    assert await f.pool.fetchval('select max_runs from workflow.model_campaigns')==3
    assert dict(await f.pool.fetchrow('select * from workflow.model_grants'))==before
    with pytest.raises(Exception,match='immutable'):await f.pool.execute('delete from pa.activity_extensions')
    for _ in range(3):
        identifier,_,_=await f.create()
        service=PAModelBudget(f.pa.database_url)
        try:await service.authorize(identifier,f.run['run_id'],AUTH,'controlled-fixture')
        finally:await service.close()
    assert await f.pool.fetchval('select count(*) from pa.model_authorizations')==3
    assert (await manager.snapshot())['budgets'][0]['activities']==4
    assert await f.pool.fetchval('select count(*) from pa.model_calls')==0

async def test_pa_concurrent_extension_proposals_require_new_revision(execution_case):
    f=execution_case;manager,grant_id,_=await setup(f)
    proposals=[await manager.create('EXTEND_PA_ACTIVITIES',ExtensionRequest(grant_id=grant_id,base_revision=0,additional_activities=1,reason='不同的申请 '+str(i)),'concurrent-extra-'+str(i)) for i in range(2)]
    results=await asyncio.gather(*(manager.review(p['request_id'],'APPROVED',AUTH,'批准受控请求') for p in proposals),return_exceptions=True)
    assert sum(isinstance(r,dict) for r in results)==1
    assert sum(isinstance(r,ValueError) and str(r)=='PA_EXTENSION_REVISION_CHANGED' for r in results)==1
    assert await f.pool.fetchval('select count(*) from pa.management_decisions')==1

async def test_pa_exhausted_policy_is_visible_in_audit_but_not_selectable(execution_case):
    f=execution_case;manager,grant_id,_=await setup(f);policy_id=await policy(f,manager,grant_id)
    app=FastAPI();app.state.pa_inputs=f.pa;app.include_router(router)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://owned.test') as client:
        assert len((await client.get('/v1/pa-workflows/accounts')).json()['policies'])==1
        for i in range(2):
            identifier,plan,_=await f.create()
            await f.pa.approve(identifier,plan.identity(),'consume-controlled-policy-'+str(i),policy_id=policy_id)
        assert (await manager.snapshot())['policies'][0]['state']=='EXHAUSTED'
        assert (await client.get('/v1/pa-workflows/accounts')).json()['policies']==[]
    assert await f.pool.fetchval('select count(*) from trading.orders')==0
    assert await f.pool.fetchval('select count(*) from pa.model_calls')==0

async def test_pa_model_link_review_and_kafka_admission_commit_together(execution_case):
    f=execution_case;manager,grant_id,before=await setup(f);identifier,_,_=await f.create()
    await f.pool.execute("update pa.runs set state='ANALYZING',reason='PA_MODEL_BUDGET_REQUIRED' where run_id=$1::uuid",identifier)
    await f.pool.execute('''insert into pa.data_requests(request_id,tenant_id,idempotency_key,request,request_hash,account_id,state)
        select run_id,tenant_id,idempotency_key,request,request_hash,account_id,'ANALYZING' from pa.runs where run_id=$1::uuid''',identifier)
    proposed=await manager.create('LINK_MODEL',LinkRequest(grant_id=grant_id,run_id=identifier,reason='关联原有模型授权'),'link-original-authority')
    assert await f.pool.fetchval('select count(*) from pa.model_authorizations')==0
    await manager.review(proposed['request_id'],'APPROVED',AUTH,'批准关联同一授权')
    assert await f.pool.fetchval('select count(*) from pa.model_authorizations')==1
    assert await f.pool.fetchval("select count(*) from core.dispatch_tasks where kind='pa-workflow' and payload->>'phase'='DIAGNOSIS'")==1
    assert (await manager.snapshot(identifier))['authorization']['grant_id'] is not None
    assert dict(await f.pool.fetchrow('select * from workflow.model_grants'))==before
    assert await f.pool.fetchval('select count(*) from pa.model_calls')==0

async def test_pa_extension_keeps_unknown_reservation_and_unknown_link_is_rejected(execution_case):
    f=execution_case;manager,grant_id,_=await setup(f);identifier,_,_=await f.create()
    service=PAModelBudget(f.pa.database_url)
    try:await service.authorize(identifier,f.run['run_id'],AUTH,'controlled-fixture')
    finally:await service.close()
    await f.pool.execute("update pa.runs set state='ANALYZING' where run_id=$1::uuid",identifier)
    async with f.pool.acquire() as c,c.transaction():
        await c.execute('update workflow.model_grants set reserved_cny=2.02')
        await c.execute('''insert into pa.model_calls(call_id,run_id,grant_id,stage,request_hash,origin,price_policy,state,reservation_cny,error_code)
            values($1::uuid,$2::uuid,$3::uuid,'DIAGNOSIS',$4,'DETERMINISTIC_FIXTURE',$5::jsonb,'UNKNOWN',2.02,'CONTROLLED_UNKNOWN')''',new_uuid7(),identifier,grant_id,'f'*64,json.dumps(PRICE_POLICY))
    before=dict(await f.pool.fetchrow('select * from workflow.model_grants'))
    proposed=await manager.create('EXTEND_PA_ACTIVITIES',ExtensionRequest(grant_id=grant_id,base_revision=0,additional_activities=1,reason='追加次数不清除未知账单'),'extend-with-unknown')
    await manager.review(proposed['request_id'],'APPROVED',AUTH,'保留全部未知预留')
    assert dict(await f.pool.fetchrow('select * from workflow.model_grants'))==before
    with pytest.raises(ValueError,match='UNKNOWN_MODEL_RESULT'):await manager.create('LINK_MODEL',LinkRequest(grant_id=grant_id,run_id=identifier,reason='不得借关联重试未知请求'),'never-clear-unknown')
    budget=(await manager.snapshot())['budgets'][0]
    assert budget['unresolved_calls']==1 and budget['reserved_cny']==Decimal('2.02')

async def test_pa_auto_policy_needs_operator_proof_then_revoke_cancels_via_kafka(execution_case):
    f=execution_case;manager,grant_id,_=await setup(f);until=await f.pool.fetchval("select clock_timestamp()+interval '1 hour'")
    proposal=await manager.create('AUTO_POLICY',PolicyRequest(grant_id=grant_id,account_id=f.account,actions=('ENTER_LONG',),maximum_notional='100000',maximum_loss='2000',maximum_plans=2,valid_until=until,reason='提交待审核自动政策'),'policy-needs-proof',MODEL)
    with pytest.raises(ValueError,match='QUALIFICATION_REQUIRED'):await manager.review(proposal['request_id'],'APPROVED',AUTH,'缺少技术资格证据',current_model=MODEL)
    assert await f.pool.fetchval('select count(*) from pa.auto_policies')==0
    result=await manager.review(proposal['request_id'],'APPROVED',AUTH,'本机审核技术证据',qualification=proof(f,until),current_model=MODEL)
    order,_,_=await controlled_accept(f,policy_id=result['policy_id'])
    revoked=await manager.revoke(result['policy_id'],'revoke-owned-policy','用户撤回此自动政策')
    assert revoked==await manager.revoke(result['policy_id'],'revoke-owned-policy','用户撤回此自动政策')
    assert revoked['ordinary_cancellations_dispatched']==1
    command=str(await f.pool.fetchval('select command_id from pa.order_commands'))
    assert (await deliver(f,{'command_id':command}))['status']=='CANCELLED'
    assert (await manager.snapshot())['policies'][0]['state']=='REVOKED'
    assert await f.pool.fetchval('select count(*) from trading.fills')==0
    assert await f.pool.fetchval('select count(*) from pa.model_calls')==0

async def test_pa_policy_expiry_dispatches_cancel_but_retains_partial_protection(execution_case):
    from dataclasses import replace
    f=execution_case;manager,grant_id,_=await setup(f);until=await f.pool.fetchval("select clock_timestamp()+interval '3 seconds'")
    policy_id=await policy(f,manager,grant_id,until)
    order,_,_=await controlled_accept(f,policy_id=policy_id,bar=f.bars[-4])
    async with f.pool.acquire() as c,c.transaction():await f.execution.writer.ledger.fill_order(c,order.order_id,replace(f.bars[-3],volume=Decimal('2000')),previous_close=f.bars[-4].close)
    while await f.pool.fetchval('select clock_timestamp()')<until:await asyncio.sleep(.05)
    await f.pa.recover_due();dispatch=str(await f.pool.fetchval('select dispatch_id from pa.policy_expiries where policy_id=$1::uuid',policy_id))
    async def expire(grant):return bool(await manager.revoke(policy_id,'policy-expiry:'+policy_id,'PA_POLICY_EXPIRED',lease=grant))
    worker,_=await kafka_delivery(f.pa.database_url,'pa-workflow',dispatch,expire);await worker.repository.close()
    command=str(await f.pool.fetchval('select command_id from pa.order_commands'))
    await deliver(f,{'command_id':command})
    assert await f.pool.fetchval("select remaining_quantity from trading.protective_exit_rules where state='V1_ACTIVE'")==100
    assert await f.pool.fetchval('select net_quantity from trading.positions where account_id=$1::uuid',f.account)==100

async def test_pa_policy_revoke_races_partial_fill_without_lock_inversion(execution_case,monkeypatch):
    from dataclasses import replace
    from platforms.workflow_hub.application import pa_order_context
    f=execution_case;manager,grant_id,_=await setup(f);policy_id=await policy(f,manager,grant_id)
    order,_,_=await controlled_accept(f,policy_id=policy_id,bar=f.bars[-4])
    entered=asyncio.Event();resume=asyncio.Event();original=pa_order_context.fill_denial
    async def gated(c,row,bar):
        entered.set();await resume.wait();return await original(c,row,bar)
    monkeypatch.setattr(pa_order_context,'fill_denial',gated)
    async def fill():
        async with f.pool.acquire() as c,c.transaction():
            return await f.execution.writer.ledger.fill_order(c,order.order_id,replace(f.bars[-3],volume=Decimal('2000')),previous_close=f.bars[-4].close)
    filling=asyncio.create_task(fill());await asyncio.wait_for(entered.wait(),3)
    revoking=asyncio.create_task(manager.revoke(policy_id,'race-policy-revoke','并发撤销与部分成交'))
    try:
        await asyncio.sleep(.1);assert not revoking.done()
    finally:resume.set()
    results=await asyncio.wait_for(asyncio.gather(filling,revoking),5)
    assert results[0]['receipt']['fill_id']
    await deliver(f,{'command_id':str(await f.pool.fetchval('select command_id from pa.order_commands'))})
    assert await f.pool.fetchval('select net_quantity from trading.positions where account_id=$1::uuid',f.account)==100
    assert await f.pool.fetchval("select remaining_quantity from trading.protective_exit_rules where state='V1_ACTIVE'")==100
    assert await f.pool.fetchval('select count(*) from trading.fills')==1

async def test_pa_http_management_cannot_self_approve_or_supply_qualification(execution_case,monkeypatch):
    f=execution_case;manager,grant_id,_=await setup(f);app=FastAPI();app.state.pa_inputs=f.pa;app.include_router(router)
    monkeypatch.setenv('WORKFLOW_B_MODEL_METADATA',json.dumps(MODEL))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://owned.test') as client:
        before=(await client.get('/v1/pa-workflows/management')).json()
        assert AUTH not in json.dumps(before)
        r=await client.post('/v1/pa-workflows/management/activity-extensions',json={'grant_id':grant_id,'additional_activities':1,'base_revision':0,'reason':'前端只提交申请'},headers={'Idempotency-Key':'http-extension-request'})
        assert r.status_code==202 and r.json()['request']['state']=='PENDING_REVIEW'
        rid=r.json()['request']['request_id']
        assert (await client.post('/v1/pa-workflows/management/'+rid+'/approve',json={'passed':True})).status_code==404
        bad=await client.post('/v1/pa-workflows/management/activity-extensions',json={'grant_id':grant_id,'additional_activities':1,'base_revision':0,'reason':'不允许自行增加金额','authorized_cny':100},headers={'Idempotency-Key':'http-forbidden-amount'})
        assert bad.status_code==422
        bad_policy=await client.post('/v1/pa-workflows/management/auto-policies',json={'grant_id':grant_id,'account_id':f.account,'actions':['ENTER_LONG'],'maximum_notional':'100000','maximum_loss':'2000','maximum_plans':1,'valid_until':(await f.pool.fetchval("select clock_timestamp()+interval '1 hour'")).isoformat(),'reason':'前端不得自证技术资格','qualification':{'passed':True}},headers={'Idempotency-Key':'http-forbidden-proof'})
        assert bad_policy.status_code==422
        assert await f.pool.fetchval('select count(*) from pa.activity_extensions')==0

async def test_pa_rejection_is_final_and_model_version_cannot_drift(execution_case):
    f=execution_case;manager,grant_id,_=await setup(f)
    request=await manager.create('EXTEND_PA_ACTIVITIES',ExtensionRequest(grant_id=grant_id,base_revision=0,additional_activities=1,reason='审核拒绝的受控申请'),'reject-then-never-approve')
    await manager.review(request['request_id'],'REJECTED',AUTH,'本机操作者拒绝')
    with pytest.raises(ValueError,match='ALREADY_REVIEWED'):await manager.review(request['request_id'],'APPROVED',AUTH,'不可翻转原决定')
    until=await f.pool.fetchval("select clock_timestamp()+interval '1 hour'")
    proposal=await manager.create('AUTO_POLICY',PolicyRequest(grant_id=grant_id,account_id=f.account,actions=('ENTER_LONG',),maximum_notional='100000',maximum_loss='2000',maximum_plans=1,valid_until=until,reason='版本必须保持一致'),'fixed-model-policy',MODEL)
    with pytest.raises(ValueError,match='CONFIGURATION_CHANGED'):await manager.review(proposal['request_id'],'APPROVED',AUTH,'拒绝模型版本漂移',qualification=proof(f,until),current_model=MODEL|{'configuration_hash':'a'*64})
    with pytest.raises(ValueError,match='QUALIFICATION_SCOPE'):await manager.review(proposal['request_id'],'APPROVED',AUTH,'拒绝其他账户证据',qualification=proof(f,until)|{'account_id':new_uuid7()},current_model=MODEL)
    assert await f.pool.fetchval('select count(*) from pa.auto_policies')==0
    assert await f.pool.fetchval('select count(*) from pa.management_decisions')==1
