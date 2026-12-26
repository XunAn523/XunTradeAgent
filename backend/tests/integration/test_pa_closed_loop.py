"""Controlled historical plans, actual PG/Kafka/CH; no paid model or elapsed-day claim."""
from dataclasses import replace
import asyncio
from decimal import Decimal
import json
import pytest
from platforms.workflow_hub.application.pa_orders import PAOrders
from platforms.workflow_hub.application.pa_feedback import PAFeedback
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from tests.integration.test_pa_execution import execution_case,controlled_accept,auto_policy
from tests.integration.test_pa_order_lifecycle import deliver
from tests.integration.test_pa_feedback import audit
from tests.integration.test_kafka_dispatch import dispatch_environment

@pytest.mark.parametrize('exit_kind',['stop','take_profit'])
async def test_pa_complete_controlled_fill_cancel_protection_feedback_loop(execution_case,exit_kind):
    f=execution_case;order,identifier,_=await controlled_accept(f,bar=f.bars[-4],stop_distance='.20')
    orders=PAOrders(f.pa,f.execution.writer.ledger);partial=replace(f.bars[-3],volume=Decimal('2000'))
    async with f.pool.acquire() as c,c.transaction():first=await f.execution.writer.ledger.fill_order(c,order.order_id,partial,previous_close=f.bars[-4].close)
    assert first['receipt']['fill_id']
    async with f.pool.acquire() as c,c.transaction():assert (await f.execution.writer.ledger.fill_order(c,order.order_id,partial,previous_close=f.bars[-4].close))['replayed']
    before=await audit(f,identifier,cause='CONTROLLED_PARTIAL_LOOP')
    partial_body=json.loads(before['body'])
    assert partial_body['financial']['quantity']=='100'
    assert [rule['state'] for rule in partial_body['account_context']['protection']]==['V1_ACTIVE']
    command=await orders.request_cancel(identifier,order.order_id,'closed-loop-cancel-remainder')
    assert (await deliver(f,command))['status']=='CANCELLED'
    assert await f.pool.fetchval("select remaining_quantity from trading.protective_exit_rules where state='V1_ACTIVE'")==100
    rule=await f.pool.fetchrow('select stop_loss_price,take_profit_price from trading.protective_exit_rules')
    bar=replace(f.bars[-1],**({'low':rule['stop_loss_price']-Decimal('.10')} if exit_kind=='stop' else {'high':rule['take_profit_price']+Decimal('.10')}))
    matcher=PostgresPaperMatchingService(f.pa.database_url)
    try:
        async with f.pool.acquire() as c,c.transaction():count,handled=await matcher._protect(c,f.account,bar,f.bars[-2].close)
        assert count==1 and handled
        async with f.pool.acquire() as c,c.transaction():assert (await matcher._protect(c,f.account,bar,f.bars[-2].close))[0]==0
    finally:await matcher.close()
    after=await audit(f,identifier,cause='CONTROLLED_PROTECTIVE_EXIT_LOOP')
    assert after==await audit(f,identifier,cause='CONTROLLED_PROTECTIVE_EXIT_LOOP')
    body=json.loads(after['body']);assert body['financial']['quantity']=='0' and body['financial']['fill_count']==2
    # Retain terminal evidence in the ledger without blocking natural roundtrips.
    assert await f.pool.fetchval("select count(*) from trading.protective_exit_rules where state='TRIGGERED' and remaining_quantity=0")==1
    assert body['account_context']['protection']==[] and body['account_context']['pending_orders']==[]
    assert Decimal(body['financial']['total_fees'])==await f.pool.fetchval('select sum(fee) from trading.fills')
    assert [body]==await f.analytics.read_points(str(after['projection_id']),'reconciliations',0,1)
    assert body['actual_runtime_sessions']==0 and not body['live_qualified'] and not body['real_alpha_qualified']
    assert body['feedback']['next_action']=='REVIEW_PA_DIAGNOSIS' and not body['feedback']['automatic_prompt_change']
    feedback=PAFeedback(f.pa,f.analytics,f.execution.writer.ledger)
    readonly=await feedback.collect(identifier,read_only=True)
    assert readonly['financial']==body['financial']
    from platforms.workflow_hub.application.loop_acceptance import LoopAcceptance,state
    inspection=LoopAcceptance(f.pa.database_url)
    try:
        gates=await inspection.workflow_pa(identifier)
        assert state(gates)=='WAIT'
        assert next(g for g in gates if g['name']=='pa_finance')['state']=='PASS'
        assert next(g for g in gates if g['name']=='pa_feedback')['state']=='PASS'
        assert next(g for g in gates if g['name']=='pa_actual_roundtrip')['evidence']['wall_clock_eligible_fills']==0
        assert next(g for g in gates if g['name']=='pa_actual_roundtrip')['evidence']['linked_to_latest_cycle']
    finally:await inspection.close()
    assert await f.pool.fetchval('select count(*) from trading.orders')==2
    assert await f.pool.fetchval('select count(*) from pa.model_calls')==0
    assert await f.pool.fetchval("select count(*) from trading.protective_exit_rules where state in ('V1_ACTIVE','EXIT_PENDING')")==0
    assert (await f.pa.get(identifier))['state']=='OBSERVING'
    assert await f.pool.fetchrow('select * from pa.reconciliations where reconciliation_id=$1',before['reconciliation_id'])==before

async def test_direct_pa_fill_and_closed_bar_matching_share_lock_order(execution_case,monkeypatch):
    from platforms.trading_hub.application import paper_matching_service
    f=execution_case;order,_,_=await controlled_accept(f,bar=f.bars[-4])
    partial=replace(f.bars[-3],volume=Decimal('2000'))
    entered=asyncio.Event();resume=asyncio.Event();original=paper_matching_service.paper_session
    async def gated(c,bar,context):
        result=await original(c,bar,context);entered.set();await resume.wait();return result
    matcher=PostgresPaperMatchingService(f.pa.database_url)
    assert await matcher.match_closed_bar(f.bars[-4])==0  # prior-close cursor, not a fill
    monkeypatch.setattr(paper_matching_service,'paper_session',gated)
    async def direct():
        async with f.pool.acquire() as c,c.transaction():return await f.execution.writer.ledger.fill_order(c,order.order_id,partial,previous_close=f.bars[-4].close)
    matching=asyncio.create_task(matcher.match_closed_bar(partial));await asyncio.wait_for(entered.wait(),3)
    filling=asyncio.create_task(direct())
    try:
        await asyncio.sleep(.1);assert not filling.done()
        resume.set();count,result=await asyncio.wait_for(asyncio.gather(matching,filling),5)
        assert count==1 and result['replayed']
        assert await f.pool.fetchval('select count(*) from trading.fills')==1
        assert await f.pool.fetchval('select net_quantity from trading.positions where account_id=$1::uuid',f.account)==100
    finally:
        resume.set()
        for task in (matching,filling):
            if not task.done():task.cancel()
        await asyncio.gather(matching,filling,return_exceptions=True);await matcher.close()

async def test_closed_bar_matcher_serializes_auto_policy_before_account(execution_case,monkeypatch):
    from platforms.workflow_hub.application.pa_management import PAManagement
    f=execution_case;policy_id=await auto_policy(f)
    order,_,_=await controlled_accept(f,bar=f.bars[-4],policy_id=policy_id)
    matcher=PostgresPaperMatchingService(f.pa.database_url)
    assert await matcher.match_closed_bar(f.bars[-4])==0
    entered=asyncio.Event();resume=asyncio.Event();original=matcher._protect
    async def gated(*args):entered.set();await resume.wait();return await original(*args)
    monkeypatch.setattr(matcher,'_protect',gated)
    matching=asyncio.create_task(matcher.match_closed_bar(replace(f.bars[-3],volume=Decimal('2000'))))
    await asyncio.wait_for(entered.wait(),3)
    revoking=asyncio.create_task(PAManagement(f.pa).revoke(policy_id,'closed-bar-revoke-race','受控撮合与政策撤销竞争'))
    try:
        await asyncio.sleep(.1);assert not revoking.done()
        resume.set();count,result=await asyncio.wait_for(asyncio.gather(matching,revoking),5)
        assert count==1 and result['ordinary_cancellations_dispatched']==1
        await deliver(f,{'command_id':str(await f.pool.fetchval('select command_id from pa.order_commands'))})
        assert await f.pool.fetchval('select net_quantity from trading.positions where account_id=$1::uuid',f.account)==100
        assert await f.pool.fetchval("select remaining_quantity from trading.protective_exit_rules where state='V1_ACTIVE'")==100
    finally:
        resume.set()
        for task in (matching,revoking):
            if not task.done():task.cancel()
        await asyncio.gather(matching,revoking,return_exceptions=True);await matcher.close()
