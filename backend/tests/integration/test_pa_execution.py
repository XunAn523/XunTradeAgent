"""PA acceptance on real Kafka/PG/CH; historical fill fixtures are explicitly controlled."""
import asyncio,json
from datetime import timedelta
from decimal import Decimal
import pytest,pytest_asyncio
from platforms.workflow_hub.application.pa_accounts import provision
from platforms.workflow_hub.application.pa_inputs import PAInputs,account_context
from platforms.workflow_hub.application.pa_execution import PAExecution
from platforms.workflow_hub.domain.pa_plans import PAPlan,PAAutoPolicy
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.adapters.analytics import AnalyticsStore
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce
from platforms.data_hub.domain.instrument import AssetClass
from tests.workflow_support import synthetic_study
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery

@pytest_asyncio.fixture
async def execution_case(dispatch_environment,tmp_path):
    f=await synthetic_study(dispatch_environment,tmp_path/'snapshots');f.pa=PAInputs(dispatch_environment,f.snapshots);f.pool=await f.pa.pool()
    f.analytics=AnalyticsStore(dispatch_environment);f.execution=PAExecution(f.pa,f.analytics.facts)
    f.account=await provision(f.pa,'EQUITY:CN.SSE:600519','pa-dedicated-test-account')
    assert f.account==await provision(f.pa,'EQUITY:CN.SSE:600519','pa-dedicated-test-account')
    await f.analytics.facts.append_bar_revisions(asset_class=AssetClass.EQUITY,bars=f.bars)
    async def create(*,bar=None,action='ENTER_LONG',quantity='200',cancel_order_id=None,stop_distance='1',valid_until=None):
        bar=bar or f.bars[-1];identifier=new_uuid7();now=await f.pool.fetchval('select clock_timestamp()')
        async with f.pool.acquire() as c,c.transaction():ctx=await account_context(c,f.account,bar.instrument_id)
        snapshot=await f.pool.fetchrow('select snapshot_id,snapshot_hash from market.dataset_snapshots limit 1')
        request={'instrument_id':bar.instrument_id,'quantity':200,'objective':'受控 PA 执行组件','approval_mode':'HUMAN_CONFIRMED',
            'model':{'origin':'DETERMINISTIC_FIXTURE','provider_id':'controlled-fixture','configuration_hash':'f'*64,'prompt_version':'pa-controlled-v1'}}
        await f.pool.execute('''insert into pa.runs(run_id,tenant_id,idempotency_key,request,request_hash,account_id,snapshot_id,snapshot_hash,
            account_context,account_context_hash,model_configuration_hash,prompt_version,state)
            values($1::uuid,$2::uuid,$1,$3::jsonb,$4,$5::uuid,$6,$7,$8::jsonb,$9,$10,'pa-controlled-v1','ANALYZING')''',
            identifier,LOCAL_TENANT_ID,json.dumps(request),canonical_hash(request),f.account,snapshot['snapshot_id'],snapshot['snapshot_hash'],json.dumps(ctx),canonical_hash(ctx),'f'*64)
        plan=PAPlan.model_validate({'account_id':f.account,'instrument_id':bar.instrument_id,'snapshot_id':snapshot['snapshot_id'],'snapshot_hash':snapshot['snapshot_hash'],
            'account_context_hash':canonical_hash(ctx),'action':action,'quantity':quantity,'reference_price':str(bar.close),'stop_loss_price':str(bar.close-Decimal(stop_distance)) if action=='ENTER_LONG' else None,
            'take_profit_price':str(bar.close+2) if action=='ENTER_LONG' else None,'cancel_order_id':cancel_order_id,'valid_until':valid_until or now+timedelta(days=2)})
        row=await f.pa.install(identifier,plan,'a'*64)
        return identifier,plan,str(row['plan_id'])
    f.create=create
    try:yield f
    finally:await f.execution.close();await f.analytics.close();await f.pa.close();await f.repo.close();await f.snapshots.close()

async def auto_policy(f):
    now=await f.pool.fetchval('select clock_timestamp()');identifier=new_uuid7()
    body=PAAutoPolicy(account_id=f.account,instrument_id='EQUITY:CN.SSE:600519',model_configuration_hash='f'*64,prompt_version='pa-controlled-v1',actions=('ENTER_LONG',),valid_until=now+timedelta(hours=1)).model_dump(mode='json')
    proof={'passed':True,'scope':'SYNTHETIC_PAPER_ONLY','live_qualified':False,'fixture':'EXPLICIT_APPROVAL_COMPONENT_PREREQUISITE'}
    await f.pool.execute('insert into pa.auto_policies(policy_id,account_id,body,policy_hash,qualification,qualification_hash) values($1::uuid,$2::uuid,$3::jsonb,$4,$5::jsonb,$6)',identifier,f.account,json.dumps(body),canonical_hash(body),json.dumps(proof),canonical_hash(proof))
    return identifier

@pytest.mark.parametrize('mode',['HUMAN_CONFIRMED','AUTO'])
async def test_pa_approval_actual_kafka_acceptance_and_duplicate_identity(execution_case,mode):
    f=execution_case;identifier,plan,plan_id=await f.create();policy=await auto_policy(f) if mode=='AUTO' else None
    results=await asyncio.gather(*(f.pa.approve(identifier,plan.identity(),'repeated-confirmation',policy_id=policy) for _ in range(3)))
    assert len({r['approval_id'] for r in results})==1
    row=await f.pool.fetchrow("select * from core.dispatch_tasks where kind='pa-workflow' and aggregate_id=$1 and payload->>'phase'='EXECUTION'",identifier)
    errors=[]
    async def checked(grant):
        try:return await f.execution.execute(grant)
        except Exception as error:errors.append((type(error).__name__,str(error)));raise
    worker,record=await kafka_delivery(f.pa.database_url,'pa-workflow',str(row['dispatch_id']),checked)
    try:await worker.process(record)
    finally:await worker.repository.close()
    assert not errors,errors
    assert await f.pool.fetchval('select count(*) from pa.executions')==1
    assert await f.pool.fetchval('select count(*) from trading.orders')==1
    intent=await f.pool.fetchrow('select * from trading.order_intents')
    assert intent['source_type']=='AGENT' and intent['source_id']==plan_id and intent['client_order_id']=='pa-plan:'+plan_id
    assert (await f.pa.get(identifier))['state']=='EXECUTING'
    assert await f.pool.fetchval('select count(*) from trading.fills')==0

@pytest.mark.parametrize('reason',['account','policy','quote'])
async def test_pa_execution_rechecks_current_authority(execution_case,reason,monkeypatch):
    f=execution_case;identifier,plan,plan_id=await f.create();policy=await auto_policy(f)
    await f.pa.approve(identifier,plan.identity(),'one-confirmation',policy_id=policy)
    if reason=='account':
        # Explicit controlled cash ledger change: the frozen account hash must fail.
        await f.pool.execute("update trading.account_balances set available_cash=available_cash+1 where account_id=$1::uuid",f.account)
        await f.pool.execute("update trading.cash_ledger_entries set amount=amount+1 where account_id=$1::uuid",f.account)
    elif reason=='policy':await f.pool.execute("insert into pa.policy_revocations(policy_id,reason) values($1::uuid,'CONTROLLED')",policy)
    else:
        from dataclasses import replace
        changed=replace(f.bars[-1],revision=f.bars[-1].revision+1,close=f.bars[-1].close+Decimal('.01'))
        async def changed_view(**query):return (changed,)
        monkeypatch.setattr(f.analytics.facts,'latest_closed_bars',changed_view)
    task=await f.pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='pa-workflow' and aggregate_id=$1 and payload->>'phase'='EXECUTION'",identifier)
    grant=await f.pa.claim(str(task),'pa-workflow','controlled-recheck')
    with pytest.raises(ValueError):await f.execution.execute(grant)
    assert await f.pool.fetchval('select count(*) from trading.orders')==0

async def controlled_accept(f,*,action='ENTER_LONG',quantity='200',bar=None,cancel_order_id=None,stop_distance='1',policy_id=None,valid_until=None):
    bar=bar or f.bars[-3];identifier,plan,plan_id=await f.create(bar=bar,action=action,quantity=quantity,cancel_order_id=cancel_order_id,stop_distance=stop_distance,valid_until=valid_until)
    await f.pa.approve(identifier,plan.identity(),'controlled-accept:'+plan_id,policy_id=policy_id)
    quote=QuoteSnapshot('parquet_replay',bar.instrument_id,bar.timeframe,bar.close,bar.close_time,canonical_hash(bar.to_dict()))
    intent=OrderIntent(bar.instrument_id,AssetClass.EQUITY,OrderSide.BUY if action=='ENTER_LONG' else OrderSide.SELL,OrderType.MARKET,plan.quantity,None,plan.stop_loss_price,plan.take_profit_price,TimeInForce.GTC,quote,'pa-plan:'+plan_id)
    async with f.pool.acquire() as c,c.transaction():
        accepted=await f.execution.writer.accept(c,intent,account_id=f.account,source_type='AGENT',source_id=plan_id,frozen={'pa_order_request':{'plan_id':plan_id}})
        # Explicit historical execution-component prerequisite, not elapsed runtime.
        await c.execute('update trading.orders set submitted_at=$2 where order_id=$1::uuid',accepted.order_id,bar.close_time)
        await c.execute("update pa.runs set state='EXECUTING' where run_id=$1::uuid",identifier)
    return accepted,identifier,plan_id

async def test_pa_uses_shared_cash_position_fee_and_protection_ledger(execution_case):
    f=execution_case;accepted,identifier,plan_id=await controlled_accept(f)
    async with f.pool.acquire() as c,c.transaction():
        result=await f.execution.writer.ledger.fill_order(c,accepted.order_id,f.bars[-2],previous_close=f.bars[-3].close)
    assert result['receipt'] and result['receipt']['fill_id'],result
    async with f.pool.acquire() as c,c.transaction():
        again=await f.execution.writer.ledger.fill_order(c,accepted.order_id,f.bars[-2],previous_close=f.bars[-3].close)
        ctx=await account_context(c,f.account,f.bars[-1].instrument_id)
    assert again['replayed'] and Decimal(ctx['quantity'])==200
    assert await f.pool.fetchval('select count(*) from trading.fills')==1
    assert await f.pool.fetchval("select count(*) from trading.protective_exit_rules where state='V1_ACTIVE'")==1
    assert await f.pool.fetchval('select sum(fee) from trading.fills')>0
    # T+1 is enforced by the original lot ledger; next session can close safely.
    exit_order,_,_=await controlled_accept(f,action='EXIT_LONG',bar=f.bars[-2])
    async with f.pool.acquire() as c,c.transaction():
        closed=await f.execution.writer.ledger.fill_order(c,exit_order.order_id,f.bars[-1],previous_close=f.bars[-2].close)
        ctx=await account_context(c,f.account,f.bars[-1].instrument_id)
    assert closed['receipt']['fill_id'] and Decimal(ctx['quantity'])==0
    assert not any(Decimal(p['remaining_quantity']) for p in ctx['protection'])

async def test_pa_cancel_is_owned_and_does_not_create_a_second_order(execution_case):
    f=execution_case;accepted,_,_=await controlled_accept(f)
    identifier,plan,plan_id=await f.create(action='CANCEL_ORDER',quantity='0',cancel_order_id=accepted.order_id)
    await f.pa.approve(identifier,plan.identity(),'confirm-owned-cancel')
    task=await f.pool.fetchval("select dispatch_id from core.dispatch_tasks where aggregate_id=$1 and payload->>'phase'='EXECUTION'",identifier)
    worker,_=await kafka_delivery(f.pa.database_url,'pa-workflow',str(task),f.execution.execute)
    await worker.repository.close()
    assert await f.pool.fetchval('select status from trading.orders where order_id=$1::uuid',accepted.order_id)=='CANCELLED'
    assert await f.pool.fetchval('select count(*) from trading.orders')==1
    assert (await f.pa.get(identifier))['state']=='EXECUTING'

async def test_pa_partial_fill_then_pause_cancels_remainder_and_keeps_protection(execution_case):
    from dataclasses import replace
    f=execution_case;accepted,_,_=await controlled_accept(f,bar=f.bars[-4])
    partial=replace(f.bars[-3],volume=Decimal('2000'))
    async with f.pool.acquire() as c,c.transaction():
        result=await f.execution.writer.ledger.fill_order(c,accepted.order_id,partial,previous_close=f.bars[-4].close)
    assert result['receipt']['fill_id']
    assert await f.pool.fetchval('select status from trading.orders where order_id=$1::uuid',accepted.order_id)=='PARTIALLY_FILLED'
    await f.pool.execute("update pa.account_bindings set state='PAUSED' where account_id=$1::uuid",f.account)
    async with f.pool.acquire() as c,c.transaction():
        denied=await f.execution.writer.ledger.fill_order(c,accepted.order_id,f.bars[-2],previous_close=f.bars[-3].close)
        ctx=await account_context(c,f.account,f.bars[-1].instrument_id)
    assert denied['reason']=='PA_ACCOUNT_PAUSED' and Decimal(ctx['quantity'])==100
    assert await f.pool.fetchval('select status from trading.orders where order_id=$1::uuid',accepted.order_id)=='CANCELLED'
    assert await f.pool.fetchval("select remaining_quantity from trading.protective_exit_rules where state='V1_ACTIVE'")==100

async def test_pa_reduce_then_exit_never_opens_short(execution_case):
    f=execution_case;entry,_,_=await controlled_accept(f,bar=f.bars[-4])
    async with f.pool.acquire() as c,c.transaction():await f.execution.writer.ledger.fill_order(c,entry.order_id,f.bars[-3],previous_close=f.bars[-4].close)
    reduce,_,_=await controlled_accept(f,action='REDUCE_LONG',quantity='100',bar=f.bars[-3])
    async with f.pool.acquire() as c,c.transaction():
        result=await f.execution.writer.ledger.fill_order(c,reduce.order_id,f.bars[-2],previous_close=f.bars[-3].close)
    assert result['receipt']['fill_id']
    assert await f.pool.fetchval('select net_quantity from trading.positions where account_id=$1::uuid',f.account)==100
    close,_,_=await controlled_accept(f,action='EXIT_LONG',quantity='100',bar=f.bars[-2])
    async with f.pool.acquire() as c,c.transaction():await f.execution.writer.ledger.fill_order(c,close.order_id,f.bars[-1],previous_close=f.bars[-2].close)
    assert await f.pool.fetchval('select net_quantity from trading.positions where account_id=$1::uuid',f.account)==0

async def test_pa_protective_exit_survives_pa_pause_without_model(execution_case):
    from dataclasses import replace
    from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
    f=execution_case;entry,_,_=await controlled_accept(f,stop_distance='.20')
    async with f.pool.acquire() as c,c.transaction():await f.execution.writer.ledger.fill_order(c,entry.order_id,f.bars[-2],previous_close=f.bars[-3].close)
    await f.pool.execute("update pa.account_bindings set state='PAUSED' where account_id=$1::uuid",f.account)
    stop=await f.pool.fetchval('select stop_loss_price from trading.protective_exit_rules')
    hit=replace(f.bars[-1],low=stop-Decimal('.10'))
    matcher=PostgresPaperMatchingService(f.pa.database_url)
    try:
        async with f.pool.acquire() as c,c.transaction():
            count,handled=await matcher._protect(c,f.account,hit,f.bars[-2].close)
            ctx=await account_context(c,f.account,hit.instrument_id)
        assert count==1 and handled and Decimal(ctx['quantity'])==0
        assert await f.pool.fetchval("select count(*) from trading.order_intents where source_type='PROTECTION'")==1
        assert await f.pool.fetchval('select count(*) from pa.model_calls')==0
    finally:await matcher.close()
