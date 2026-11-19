"""Shared-ledger financial tests with declared historical target/grant fixtures."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import json

import pytest

from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.workflow_paper_support import financial_account,accept_target
from platforms.data_hub.application.data_policy import resolve_profile
from platforms.trading_hub.application.paper_order_writer import PaperOrderWriter
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,TimeInForce
from platforms.data_hub.domain.instrument import AssetClass
from platforms.trading_hub.domain.execution_contracts import execution_hash
from platforms.trading_hub.domain.backtest import replay
from platforms.workflow_hub.domain.paper_targets import execution_plan


@pytest.mark.parametrize('scenario',['normal','partial','aggregate_protection'])
async def test_targets_match_backtest_cash_positions_fees_and_preserve_physical_time(scenario,dispatch_environment,f1_fixture,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    f=await financial_account(f1_fixture);writer=PaperOrderWriter(dispatch_environment)
    pool=await f.repo.pool();seed=f.bars[-1]
    bars=[seed];price=seed.close
    for index in range(3):
        day=bars[-1].open_time+timedelta(days=1)
        while day.weekday()>4:day+=timedelta(days=1)
        price=(price*(Decimal('.99') if scenario=='aggregate_protection' and index==1 else Decimal('.96') if scenario=='aggregate_protection' and index==2 else Decimal(1))+ (Decimal('.10') if index==0 or scenario!='aggregate_protection' else Decimal(0))).quantize(Decimal('.01'))
        volume=Decimal(1000 if scenario=='partial' and index==0 else 2000 if scenario=='partial' and index==1 else 1000000)
        bars.append(replace(seed,open_time=day,close_time=day+(seed.close_time-seed.open_time),open=price,close=price,
            high=price+Decimal('.02'),low=price-Decimal('.02'),volume=volume,turnover=price*volume))
    await pool.executemany('''insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,session_no,open_at,close_at,is_trading_day)
        values('CONTROLLED_F1','v1',$1,1,$2,$3,true)''',[(bar.open_time.date(),bar.open_time,bar.close_time) for bar in bars[1:]])
    targets=[Decimal('.25'),Decimal('.25'),Decimal('.25') if scenario=='aggregate_protection' else Decimal(0),None]
    try:
        for index,bar in enumerate(bars[1:],1):
            previous=bars[index-1]
            target=await accept_target(f,f1_fixture,previous,targets[index-1])
            async with pool.acquire() as c,c.transaction():
                await resolve_profile(c,'parquet_replay','EQUITY')
                await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','workflow-bundle-authority:'+str((await c.fetchval('select bundle_id from workflow.paper_bindings where binding_id=$1::uuid',f.binding_id))))
                await c.fetchrow('select account_id from trading.accounts where account_id=$1::uuid for update',f.account_id)
                await c.execute('''insert into trading.paper_market_bars(provider_id,instrument_id,timeframe,open_time,close_time,trading_session,revision,bar_hash,bar)
                    values('parquet_replay',$1,'1d',$2,$3,$4,1,$5,$6::jsonb)''',bar.instrument_id,bar.open_time,bar.close_time,bar.open_time.date(),execution_hash(bar.to_dict()),json.dumps(bar.to_dict()))
                account,_,_=await writer.ledger.load_account(c,f.account_id,bar.instrument_id,bar.open_time.date().isoformat(),f.configuration)
                plan=execution_plan(account,bar.to_dict(),target,f.configuration)
                if plan['state']=='ORDER':
                    intent=OrderIntent(bar.instrument_id,AssetClass.EQUITY,OrderSide(plan['side']),OrderType.MARKET,Decimal(plan['quantity']),
                        None,None,None,TimeInForce.DAY,target['quote'],'controlled-target:'+target['target_id'])
                    request={'workflow_bundle_request':{'binding_id':f.binding_id,'target_id':target['target_id'],
                        'execution_open':bar.open_time.isoformat(),'execution_bar_hash':execution_hash(bar.to_dict())}}
                    order=await writer.accept(c,intent,account_id=f.account_id,source_type=plan['source_type'],source_id=target['target_id'],frozen=request)
                    assert order.submitted_at>bar.close_time  # physical record time is never backdated
                    result=await writer.ledger.fill_order(c,order.order_id,bar,previous_close=previous.close)
                    assert not result['replayed']
                    assert (await writer.ledger.fill_order(c,order.order_id,bar,previous_close=previous.close))['replayed']
                    repeated=await writer.accept(c,intent,account_id=f.account_id,source_type=plan['source_type'],source_id=target['target_id'],frozen=request)
                    assert repeated.order_id==order.order_id
            f.bars.append(bar)
        rows=tuple(bar.to_dict() for bar in bars)
        def decision(index,account):
            return {'state':'SUCCEEDED','target_exposure':float(targets[index]) if targets[index] is not None else 0,
                'stop_loss_price':str(bars[index].close*Decimal('.975')),'take_profit_price':str(bars[index].close*Decimal('1.045'))}
        expected=replay(rows,None,config=f.configuration,expected_opens=[row['open_time'] for row in rows],decision=decision)
        cash=await pool.fetchval('select available_cash from trading.account_balances where account_id=$1::uuid',f.account_id)
        quantity=await pool.fetchval('select coalesce(sum(net_quantity),0) from trading.positions where account_id=$1::uuid',f.account_id)
        actual=await pool.fetch('''select i.side,f.quantity,f.price,f.fee from trading.fills f join trading.orders o using(order_id)
            join trading.order_intents i using(order_intent_id) where i.account_id=$1::uuid order by f.execution_bar_open,f.fill_id''',f.account_id)
        assert cash==Decimal(expected['final_cash']) and quantity==Decimal(expected['final_position'])
        assert sum((row['fee'] for row in actual),Decimal(0))==Decimal(expected['metrics']['total_fees'])
        assert [(row['side'],row['quantity'],row['price'],row['fee']) for row in actual]==[(t['side'],Decimal(t['quantity']),Decimal(t['price']),Decimal(t['fees'])) for t in expected['trades']]
        assert await pool.fetchval('select sum(amount) from trading.cash_ledger_entries where account_id=$1::uuid',f.account_id)==cash
        assert not await pool.fetchval("select exists(select 1 from trading.orders where broker_id='paper_cash_equity_v1')")
        assert not await pool.fetchval("select exists(select 1 from trading.orders where status in ('ACCEPTED','PARTIALLY_FILLED'))")
        if scenario=='aggregate_protection':
            assert await pool.fetchval("select count(*) from trading.order_intents where account_id=$1::uuid and source_type='PROTECTION'",f.account_id)==1
        assert not await pool.fetchval('select exists(select 1 from trading.protective_exit_rules)')
    finally:await writer.close();await f.repo.close()
