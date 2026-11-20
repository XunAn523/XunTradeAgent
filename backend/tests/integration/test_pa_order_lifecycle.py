"""Real PG/Kafka lifecycle; historical fills are explicit component prerequisites."""
import asyncio,json
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import pytest
from platforms.workflow_hub.application.pa_orders import PAOrders
from platforms.workflow_hub.application.pa_accounts import provision
from platforms.workflow_hub.application.pa_controls import PAControls
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from tests.integration.test_pa_execution import execution_case,controlled_accept
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery

async def deliver(f,command):
    row=await f.pool.fetchrow('select dispatch_id from pa.order_commands where command_id=$1::uuid',command['command_id'])
    worker,record=await kafka_delivery(f.pa.database_url,'pa-workflow',str(row['dispatch_id']),PAOrders(f.pa,f.execution.writer.ledger).execute_cancel)
    try:await worker.process(record)
    finally:await worker.repository.close()
    result=await f.pool.fetchrow('select * from pa.order_command_results where command_id=$1::uuid',command['command_id'])
    assert result is not None
    return json.loads(result['receipt'])

async def test_pa_live_view_partial_then_manual_cancel_is_unique_and_keeps_protection(execution_case):
    f=execution_case;order,run_id,_=await controlled_accept(f,bar=f.bars[-4]);service=PAOrders(f.pa,f.execution.writer.ledger)
    initial=await service.view(run_id)
    assert initial['state']=='ACCEPTED' and initial['orders'][0]['can_cancel']
    partial=replace(f.bars[-3],volume=Decimal('2000'))
    async with f.pool.acquire() as c,c.transaction():await f.execution.writer.ledger.fill_order(c,order.order_id,partial,previous_close=f.bars[-4].close)
    current=await service.view(run_id)
    assert current['state']=='PARTIALLY_FILLED' and current['orders'][0]['filled_quantity']==100
    balance=await f.pool.fetchrow('select * from trading.account_balances where account_id=$1::uuid',f.account)
    results=await asyncio.gather(*(service.request_cancel(run_id,order.order_id,'same-user-cancel') for _ in range(4)))
    assert len({r['command_id'] for r in results})==1
    assert (await service.request_cancel(run_id,order.order_id,'second-click-new-key'))['command_id']==results[0]['command_id']
    assert (await service.view(run_id))['state']=='CANCEL_PENDING'
    receipt=await deliver(f,results[0])
    assert receipt['status']=='CANCELLED' and Decimal(receipt['filled_quantity'])==100 and Decimal(receipt['cancelled_quantity'])==100
    view=await service.view(run_id);assert view['state']=='CANCELLED' and not view['orders'][0]['can_cancel']
    assert await f.pool.fetchval('select count(*) from pa.order_commands')==await f.pool.fetchval('select count(*) from pa.order_command_results')==1
    assert balance==await f.pool.fetchrow('select * from trading.account_balances where account_id=$1::uuid',f.account)
    assert await f.pool.fetchval('select count(*) from trading.fills')==1
    assert await f.pool.fetchval("select remaining_quantity from trading.protective_exit_rules where state='V1_ACTIVE'")==100

async def test_pa_cancel_cannot_use_another_run_or_account(execution_case):
    f=execution_case;order,_,_=await controlled_accept(f);service=PAOrders(f.pa)
    previous=f.account;f.account=await provision(f.pa,'EQUITY:CN.SSE:600519','another-pa-owner-test')
    other,_,_=await f.create();f.account=previous
    with pytest.raises(ValueError,match='NOT_OWNED'):await service.request_cancel(other,order.order_id,'foreign-pa-order')
    assert await f.pool.fetchval('select count(*) from pa.order_commands')==0

async def test_pa_protective_exit_cannot_be_manually_cancelled(execution_case):
    f=execution_case;entry,run_id,_=await controlled_accept(f,stop_distance='.20')
    async with f.pool.acquire() as c,c.transaction():await f.execution.writer.ledger.fill_order(c,entry.order_id,f.bars[-2],previous_close=f.bars[-3].close)
    stop=await f.pool.fetchval('select stop_loss_price from trading.protective_exit_rules');hit=replace(f.bars[-1],low=stop-Decimal('.10'),volume=Decimal(0))
    matcher=PostgresPaperMatchingService(f.pa.database_url)
    try:
        async with f.pool.acquire() as c,c.transaction():await matcher._protect(c,f.account,hit,f.bars[-2].close)
        protective=str(await f.pool.fetchval('select exit_order_id from trading.protective_exit_rules'))
        with pytest.raises(ValueError,match='PROTECTED'):await PAOrders(f.pa).request_cancel(run_id,protective,'never-cancel-protection')
        assert await f.pool.fetchval('select count(*) from pa.order_commands')==0
    finally:await matcher.close()

async def test_pa_cancel_and_fill_race_has_one_financial_outcome(execution_case):
    f=execution_case;order,run_id,_=await controlled_accept(f);service=PAOrders(f.pa,f.execution.writer.ledger)
    command=await service.request_cancel(run_id,order.order_id,'fill-cancel-contention')
    dispatch=str(await f.pool.fetchval('select dispatch_id from pa.order_commands where command_id=$1::uuid',command['command_id']))
    grant=await f.pa.claim(dispatch,'pa-workflow','controlled-contention');gate=asyncio.Event()
    async def cancel():await gate.wait();return await service.execute_cancel(grant)
    async def fill():
        await gate.wait()
        async with f.pool.acquire() as c,c.transaction():return await f.execution.writer.ledger.fill_order(c,order.order_id,f.bars[-2],previous_close=f.bars[-3].close)
    tasks=[asyncio.create_task(cancel()),asyncio.create_task(fill())];gate.set();await asyncio.gather(*tasks)
    state=await f.pool.fetchval('select status from trading.orders where order_id=$1::uuid',order.order_id)
    count=await f.pool.fetchval('select count(*) from trading.fills')
    assert (state,count) in {('CANCELLED',0),('FILLED',1)}
    assert await f.pool.fetchval('select count(*) from pa.order_command_results')==1
    assert await f.pool.fetchval('select available_cash from trading.account_balances where account_id=$1::uuid',f.account)==await f.pool.fetchval('select sum(amount) from trading.cash_ledger_entries where account_id=$1::uuid',f.account)

async def expire(f,run_id,plan_id,until):
    while await f.pool.fetchval('select clock_timestamp()')<until:await asyncio.sleep(.05)
    await f.pa.recover_due()
    dispatch=str(await f.pool.fetchval('select dispatch_id from pa.expiry_requests where plan_id=$1::uuid',plan_id))
    worker,record=await kafka_delivery(f.pa.database_url,'pa-workflow',dispatch,PAOrders(f.pa,f.execution.writer.ledger).execute_expiry)
    try:await worker.process(record)
    finally:await worker.repository.close()
    result=await f.pool.fetchrow('select * from pa.plan_terminations where plan_id=$1::uuid',plan_id)
    assert result is not None
    return json.loads(result['receipt'])

async def test_pa_expiry_is_durable_scheduled_command_and_blocks_old_approval(execution_case):
    f=execution_case;until=await f.pool.fetchval("select clock_timestamp()+interval '2 seconds'")
    run_id,plan,plan_id=await f.create(valid_until=until)
    dispatch=str(await f.pool.fetchval('select dispatch_id from pa.expiry_requests where plan_id=$1::uuid',plan_id))
    assert await f.pa.claim(dispatch,'pa-workflow','before-expiry') is None
    receipt=await expire(f,run_id,plan_id,until)
    assert receipt['disposition']=='EXPIRED' and receipt['cancelled_orders']==[]
    assert (await PAOrders(f.pa).view(run_id))['state']=='EXPIRED'
    with pytest.raises(ValueError):await f.pa.approve(run_id,plan.identity(),'expired-hash-approval')
    assert await f.pool.fetchval('select count(*) from trading.orders')==0
    assert await f.pool.fetchval('select count(*) from pa.model_calls')==0

async def test_pa_expiry_cancels_partial_remainder_without_changing_filled_position(execution_case):
    f=execution_case;until=await f.pool.fetchval("select clock_timestamp()+interval '3 seconds'")
    order,run_id,plan_id=await controlled_accept(f,bar=f.bars[-4],valid_until=until)
    async with f.pool.acquire() as c,c.transaction():await f.execution.writer.ledger.fill_order(c,order.order_id,replace(f.bars[-3],volume=Decimal('2000')),previous_close=f.bars[-4].close)
    receipt=await expire(f,run_id,plan_id,until)
    assert receipt['cancelled_orders']==[order.order_id]
    view=await PAOrders(f.pa).view(run_id);assert view['state']=='EXPIRED' and view['orders'][0]['filled_quantity']==100
    assert await f.pool.fetchval("select remaining_quantity from trading.protective_exit_rules where state='V1_ACTIVE'")==100
    assert await f.pool.fetchval('select net_quantity from trading.positions where account_id=$1::uuid',f.account)==100

async def test_pa_cancel_run_dispatches_owned_ordinary_orders_only(execution_case):
    f=execution_case;order,run_id,_=await controlled_accept(f)
    await f.pool.execute('''insert into pa.data_requests(request_id,tenant_id,idempotency_key,request,request_hash,account_id,state)
        select run_id,tenant_id,idempotency_key,request,request_hash,account_id,'ANALYZING' from pa.runs where run_id=$1::uuid''',run_id)
    result=await PAControls(f.pa).execute(run_id,'CANCEL','cancel-whole-pa-run')
    assert result['state']=='CANCELLED' and (await PAOrders(f.pa).view(run_id))['state']=='CANCEL_PENDING'
    command=str(await f.pool.fetchval('select command_id from pa.order_commands'))
    receipt=await deliver(f,{'command_id':command})
    assert receipt['status']=='CANCELLED' and receipt['reason']=='PA_RUN_CANCEL'
    assert await f.pool.fetchval('select count(*) from trading.fills')==0

async def test_pa_superseded_expiry_never_stops_the_newer_plan(execution_case):
    f=execution_case;until=await f.pool.fetchval("select clock_timestamp()+interval '2 seconds'")
    run_id,plan,old=await f.create(valid_until=until)
    edited=plan.model_copy(update={'quantity':Decimal('100')})
    newer=await f.pa.edit(run_id,edited,'newer-pa-revision')
    receipt=await expire(f,run_id,old,until)
    assert receipt['disposition']=='SUPERSEDED'
    assert (await f.pa.get(run_id))['state']=='WAITING_APPROVAL'
    assert str((await f.pa.get(run_id))['current_plan_id'])==newer['plan_id']
