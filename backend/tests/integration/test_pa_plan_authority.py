"""Controlled PG approval prerequisites; no model or execution worker is involved."""
import asyncio,json
from datetime import timedelta
from decimal import Decimal
import pytest
import pytest_asyncio
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.workflow_hub.application.pa_plans import PAPlans
from platforms.workflow_hub.domain.pa_plans import PAPlan,PAAutoPolicy
from tests.workflow_support import synthetic_study
from tests.contract.test_pa_plans import ACCOUNT,context

@pytest_asyncio.fixture
async def pa_case(fresh_database_url,tmp_path):
    f=await synthetic_study(fresh_database_url,tmp_path)
    f.pa=PAPlans(fresh_database_url);f.pool=await f.pa.pool()
    snapshot=await f.pool.fetchrow('select snapshot_id,snapshot_hash from market.dataset_snapshots limit 1')
    f.snapshot=snapshot
    await f.pool.execute("insert into pa.account_bindings(account_id,tenant_id,instrument_id,provider_id) values($1::uuid,$2::uuid,'EQUITY:CN.SSE:600519','parquet_replay')",ACCOUNT,LOCAL_TENANT_ID)
    async def create(**changes):
        identifier=new_uuid7();ctx=context();now=await f.pool.fetchval('select clock_timestamp()');request={'fixture':'CONTROLLED_PLAN_APPROVAL_NOT_RUNTIME'}
        await f.pool.execute('''insert into pa.runs(run_id,tenant_id,idempotency_key,request,request_hash,account_id,snapshot_id,snapshot_hash,
            account_context,account_context_hash,model_configuration_hash,prompt_version,state)
            values($1::uuid,$2::uuid,$1,$3::jsonb,$4,$5::uuid,$6,$7,$8::jsonb,$9,$10,'pa-plan-test-v1','ANALYZING')''',
            identifier,LOCAL_TENANT_ID,json.dumps(request),canonical_hash(request),ACCOUNT,snapshot['snapshot_id'],snapshot['snapshot_hash'],json.dumps(ctx),canonical_hash(ctx),'f'*64)
        plan=PAPlan.model_validate({'account_id':ACCOUNT,'instrument_id':ctx['instrument_id'],'snapshot_id':snapshot['snapshot_id'],
            'snapshot_hash':snapshot['snapshot_hash'],'account_context_hash':canonical_hash(ctx),'action':'ENTER_LONG','quantity':'200',
            'reference_price':'10','stop_loss_price':'9','take_profit_price':'12','valid_until':now+timedelta(hours=1),**changes})
        await f.pa.install(identifier,plan,'a'*64);return identifier,plan
    f.create=create
    try:yield f
    finally:await f.pa.close();await f.repo.close();await f.snapshots.close()

async def policy(f,*,maximum_plans=1,**changes):
    now=await f.pool.fetchval('select clock_timestamp()')
    body=PAAutoPolicy.model_validate({'account_id':ACCOUNT,'instrument_id':'EQUITY:CN.SSE:600519','model_configuration_hash':'f'*64,
        'prompt_version':'pa-plan-test-v1','actions':['ENTER_LONG'],'maximum_plans':maximum_plans,'valid_until':now+timedelta(hours=1),**changes}).model_dump(mode='json')
    proof={'scope':'SYNTHETIC_PAPER_ONLY','passed':True,'live_qualified':False,'fixture':'EXPLICIT_APPROVAL_COMPONENT_PREREQUISITE'};identifier=new_uuid7()
    await f.pool.execute('''insert into pa.auto_policies(policy_id,account_id,body,policy_hash,qualification,qualification_hash)
        values($1::uuid,$2::uuid,$3::jsonb,$4,$5::jsonb,$6)''',identifier,ACCOUNT,json.dumps(body),canonical_hash(body),json.dumps(proof),canonical_hash(proof))
    return identifier

async def test_human_auto_race_accepts_one_plan_approval_and_preserves_finances(pa_case):
    f=pa_case;identifier,plan=await f.create();auto=await policy(f)
    before=await f.pool.fetch('select * from trading.account_balances order by account_id,currency')
    results=await asyncio.gather(*(f.pa.approve(identifier,plan.identity(),'same-human-key') for _ in range(4)),f.pa.approve(identifier,plan.identity(),'same-auto-key',policy_id=auto))
    assert len({r['approval_id'] for r in results})==1
    assert await f.pool.fetchval('select count(*) from pa.approvals')==1
    assert await f.pool.fetchval('select count(*) from pa.commands')==2
    assert await f.pool.fetchval('select count(*) from trading.orders')==0
    assert before==await f.pool.fetch('select * from trading.account_balances order by account_id,currency')
    with pytest.raises(Exception,match='immutable'):await f.pool.execute('delete from pa.approvals')

async def test_edit_is_new_version_and_old_hash_cannot_be_confirmed(pa_case):
    f=pa_case;identifier,plan=await f.create()
    edited=plan.model_copy(update={'quantity':Decimal('100')})
    saved=await f.pa.edit(identifier,edited,'one-lower-quantity')
    assert saved==await f.pa.edit(identifier,edited,'one-lower-quantity') and saved['revision']==1
    with pytest.raises(ValueError,match='HASH_CHANGED'):await f.pa.approve(identifier,plan.identity(),'stale-confirmation')
    assert await f.pool.fetchval('select count(*) from pa.approvals')==0
    await f.pa.approve(identifier,edited.identity(),'current-confirmation')
    with pytest.raises(ValueError,match='UNSUBMITTED'):await f.pa.edit(identifier,edited,'already-approved-edit')
    assert await f.pool.fetchval('select count(*) from pa.plan_versions')==2

@pytest.mark.parametrize('case',['risk','quota','revoked','version','paused'])
async def test_pa_authority_rejections_leave_no_approval(pa_case,case):
    f=pa_case;identifier,plan=await f.create();auto=await policy(f,**({'model_configuration_hash':'e'*64} if case=='version' else {}))
    if case=='risk':
        with pytest.raises(ValueError,match='EXPANDS_RISK'):await f.pa.edit(identifier,plan.model_copy(update={'stop_loss_price':Decimal('8')}),'increase-loss-risk')
        return
    if case=='quota':
        second,second_plan=await f.create();await f.pa.approve(second,second_plan.identity(),'first-policy-use',policy_id=auto)
    elif case=='revoked':await f.pool.execute("insert into pa.policy_revocations(policy_id,reason) values($1::uuid,'CONTROLLED_REVOKE')",auto)
    elif case=='paused':await f.pool.execute("update pa.account_bindings set state='PAUSED'")
    with pytest.raises(ValueError):await f.pa.approve(identifier,plan.identity(),'must-not-approve',policy_id=auto)
    assert not await f.pool.fetchval('select exists(select 1 from pa.approvals where run_id=$1::uuid)',identifier)

async def test_no_trade_is_retained_without_any_approval(pa_case):
    f=pa_case;identifier,plan=await f.create(action='NO_TRADE',quantity='0',stop_loss_price=None,take_profit_price=None)
    assert (await f.pa.get(identifier))['state']=='STOPPED'
    with pytest.raises(ValueError,match='NOT_APPROVABLE'):await f.pa.approve(identifier,plan.identity(),'no-trade-approval')
    with pytest.raises(Exception,match='immutable'):await f.pool.execute('delete from pa.plan_versions')
