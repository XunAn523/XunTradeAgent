"""Controlled historical OHLC, real PG ledger. Never change shared CH facts."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import json
import pytest
from platforms.workflow_hub.domain.pa_plans import PAAutoPolicy
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.kernel.ids import new_uuid7
from tests.integration.test_pa_execution import execution_case,controlled_accept
from tests.integration.test_kafka_dispatch import dispatch_environment

def priced(bar,opened,*,volume='1000000'):
    value=Decimal(opened)
    return replace(bar,open=value,high=value+1,low=value-1,close=value,volume=Decimal(volume))

@pytest.mark.parametrize('case',['gap_notional','slipped_stop_risk'])
async def test_pa_fill_rejects_risk_before_posting_and_replays_same_receipt(execution_case,case):
    f=execution_case;reference=priced(f.bars[-3],'100')
    order,_,_=await controlled_accept(f,bar=reference,quantity='1000' if case=='gap_notional' else '900',stop_distance='.20' if case=='gap_notional' else '2.10')
    before=await f.pool.fetchrow('select * from trading.account_balances where account_id=$1::uuid',f.account)
    execution=priced(f.bars[-2],'100.40' if case=='gap_notional' else '100.04')
    async with f.pool.acquire() as c,c.transaction():result=await f.execution.writer.ledger.fill_order(c,order.order_id,execution,previous_close=100)
    receipt=result['receipt'];expected='PA_FILL_NOTIONAL_LIMIT' if case=='gap_notional' else 'PA_FILL_STOP_RISK_LIMIT'
    assert receipt['reason']==expected and receipt['state']=='CANCELLED' and receipt['fill_id'] is None
    assert receipt['pa_risk_check']['allowed'] is False
    async with f.pool.acquire() as c,c.transaction():replayed=await f.execution.writer.ledger.fill_order(c,order.order_id,execution,previous_close=100)
    assert replayed['replayed'] and replayed['receipt']==receipt
    assert await f.pool.fetchval('select count(*) from trading.fills')==0
    assert before==await f.pool.fetchrow('select * from trading.account_balances where account_id=$1::uuid',f.account)
    assert await f.pool.fetchval('select count(*) from trading.cash_ledger_entries where account_id=$1::uuid',f.account)==1
    assert await f.pool.fetchval("select count(*) from trading.order_events where event_type='order.cancelled'")==1

async def test_pa_partial_risk_rejects_only_remainder_keeps_paid_fees_and_protection(execution_case):
    f=execution_case;reference=priced(f.bars[-4],'100')
    order,_,_=await controlled_accept(f,bar=reference,quantity='1000',stop_distance='.50')
    first=priced(f.bars[-3],'99.80',volume='10000')
    async with f.pool.acquire() as c,c.transaction():result=await f.execution.writer.ledger.fill_order(c,order.order_id,first,previous_close=100)
    assert Decimal(result['receipt']['quantity'])==500
    balance=await f.pool.fetchrow('select * from trading.account_balances where account_id=$1::uuid',f.account)
    fees=await f.pool.fetchrow('select * from trading.paper_order_progress where order_id=$1::uuid',order.order_id)
    second=priced(f.bars[-2],'100.40')
    async with f.pool.acquire() as c,c.transaction():denied=await f.execution.writer.ledger.fill_order(c,order.order_id,second,previous_close=first.close)
    receipt=denied['receipt'];assert receipt['reason']=='PA_FILL_NOTIONAL_LIMIT' and receipt['state']=='CANCELLED'
    audit=receipt['pa_risk_check']
    assert Decimal(audit['paid_notional'])==fees['cumulative_notional']
    assert Decimal(audit['projected_entry_notional'])==fees['cumulative_notional']+500*Decimal(audit['executable_price'])
    assert Decimal(audit['remaining_quantity'])==500
    assert balance==await f.pool.fetchrow('select * from trading.account_balances where account_id=$1::uuid',f.account)
    assert fees['cumulative_commission']==await f.pool.fetchval('select cumulative_commission from trading.paper_order_progress where order_id=$1::uuid',order.order_id)
    assert await f.pool.fetchval('select count(*) from trading.fills')==1
    assert await f.pool.fetchval("select remaining_quantity from trading.protective_exit_rules where state='V1_ACTIVE'")==500
    assert await f.pool.fetchval('select net_quantity from trading.positions where account_id=$1::uuid',f.account)==500

async def test_pa_auto_policy_tighter_notional_is_frozen_and_enforced_at_fill(execution_case):
    f=execution_case;now=await f.pool.fetchval('select clock_timestamp()');policy_id=new_uuid7()
    policy=PAAutoPolicy(account_id=f.account,instrument_id='EQUITY:CN.SSE:600519',model_configuration_hash='f'*64,
        prompt_version='pa-controlled-v1',actions=('ENTER_LONG',),maximum_notional=Decimal('10000'),valid_until=now+timedelta(hours=1)).model_dump(mode='json')
    proof={'scope':'SYNTHETIC_PAPER_ONLY','passed':True,'live_qualified':False,'fixture':'CONTROLLED_FILL_RISK_AUTHORITY'}
    await f.pool.execute('insert into pa.auto_policies(policy_id,account_id,body,policy_hash,qualification,qualification_hash) values($1::uuid,$2::uuid,$3::jsonb,$4,$5::jsonb,$6)',
        policy_id,f.account,json.dumps(policy),canonical_hash(policy),json.dumps(proof),canonical_hash(proof))
    order,_,_=await controlled_accept(f,bar=priced(f.bars[-3],'100'),quantity='100',policy_id=policy_id)
    stored=json.loads(await f.pool.fetchval('select execution_context from trading.order_intents where account_id=$1::uuid',f.account))
    assert Decimal(stored['pa_plan']['risk_authority']['maximum_notional'])==10000
    async with f.pool.acquire() as c,c.transaction():result=await f.execution.writer.ledger.fill_order(c,order.order_id,priced(f.bars[-2],'100.40'),previous_close=100)
    assert result['receipt']['reason']=='PA_FILL_NOTIONAL_LIMIT'
    assert Decimal(result['receipt']['pa_risk_check']['projected_entry_notional'])<100000
    assert await f.pool.fetchval('select count(*) from trading.fills')==0
