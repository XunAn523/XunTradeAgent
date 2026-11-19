from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import json

import pytest

from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.workflow_paper_support import financial_account,accept_target
from platforms.shared.kernel.ids import new_uuid7
from platforms.trading_hub.application.paper_order_writer import PaperOrderWriter
from platforms.trading_hub.domain.execution_contracts import execution_hash
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,TimeInForce
from platforms.data_hub.domain.instrument import AssetClass
from platforms.factor_hub.domain.mining_contracts import canonical_hash


async def following(f):
    seed=f.bars[-1];opened=seed.open_time+timedelta(days=1)
    while opened.weekday()>4:opened+=timedelta(days=1)
    price=seed.close+Decimal('.1')
    bar=replace(seed,open_time=opened,close_time=opened+(seed.close_time-seed.open_time),open=price,close=price,high=price+Decimal('.02'),low=price-Decimal('.02'))
    pool=await f.repo.pool()
    await pool.execute("insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,session_no,open_at,close_at,is_trading_day) values('CONTROLLED_F1','v1',$1,1,$2,$3,true)",bar.open_time.date(),bar.open_time,bar.close_time)
    await pool.execute("""insert into trading.paper_market_bars(provider_id,instrument_id,timeframe,open_time,close_time,trading_session,revision,bar_hash,bar)
        values('parquet_replay',$1,'1d',$2,$3,$4,1,$5,$6::jsonb)""",bar.instrument_id,bar.open_time,bar.close_time,bar.open_time.date(),execution_hash(bar.to_dict()),json.dumps(bar.to_dict()))
    return bar


@pytest.mark.parametrize('failure',['late_acceptance','late_recording','revoked','disabled','quantity','fact','extra_protection'])
async def test_invalid_scheduled_target_never_creates_order_or_cash_effect(failure,dispatch_environment,f1_fixture,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    f=await financial_account(f1_fixture);writer=PaperOrderWriter(dispatch_environment)
    pool=await f.repo.pool();bar=await following(f)
    try:
        target=await accept_target(f,f1_fixture,f.bars[-1],'.25',
            accepted_at=bar.open_time+timedelta(seconds=1) if failure=='late_acceptance' else None,
            recorded_at=bar.open_time+timedelta(seconds=1) if failure=='late_recording' else None)
        quantity=(Decimal('1000000')*Decimal('.25')/bar.open//100)*100
        intent=OrderIntent(bar.instrument_id,AssetClass.EQUITY,OrderSide.BUY,OrderType.MARKET,quantity+(100 if failure=='quantity' else 0),
            None,(target['quote'].price*Decimal('.97')).quantize(Decimal('.01')) if failure=='extra_protection' else None,
            None,TimeInForce.DAY,target['quote'],'guarded:'+target['target_id'])
        request={'workflow_bundle_request':{'binding_id':f.binding_id,'target_id':target['target_id'],
            'execution_open':bar.open_time.isoformat(),'execution_bar_hash':'0'*64 if failure=='fact' else execution_hash(bar.to_dict())}}
        if failure=='revoked':
            bundle=await pool.fetchval('select bundle_id from workflow.paper_bindings where binding_id=$1::uuid',f.binding_id)
            await pool.execute("insert into workflow.bundle_revocations(revocation_id,bundle_id,reason) values($1::uuid,$2,'CONTROLLED_REVOCATION')",new_uuid7(),bundle)
        if failure=='disabled':monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','0')
        async with pool.acquire() as c:
            with pytest.raises(ValueError):
                async with c.transaction():
                    await writer.accept(c,intent,account_id=f.account_id,source_type='QUANT_STRATEGY',source_id=target['target_id'],frozen=request)
        assert await pool.fetchval('select count(*) from trading.orders')==0
        assert await pool.fetchval('select count(*) from trading.fills')==0
        assert await pool.fetchval('select available_cash from trading.account_balances where account_id=$1::uuid',f.account_id)==Decimal(1000000)
    finally:await writer.close();await f.repo.close()


async def test_preaccepted_order_cannot_move_to_another_execution_day(dispatch_environment,f1_fixture,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    f=await financial_account(f1_fixture);writer=PaperOrderWriter(dispatch_environment);pool=await f.repo.pool()
    bar=await following(f);target=await accept_target(f,f1_fixture,f.bars[-1],'.25')
    try:
        quantity=(Decimal(1000000)*Decimal('.25')/bar.open//100)*100
        intent=OrderIntent(bar.instrument_id,AssetClass.EQUITY,OrderSide.BUY,OrderType.MARKET,quantity,None,None,None,TimeInForce.DAY,target['quote'],'exact-execution-day')
        request={'workflow_bundle_request':{'binding_id':f.binding_id,'target_id':target['target_id'],
            'execution_open':bar.open_time.isoformat(),'execution_bar_hash':execution_hash(bar.to_dict())}}
        async with pool.acquire() as c,c.transaction():
            order=await writer.accept(c,intent,account_id=f.account_id,source_type='QUANT_STRATEGY',source_id=target['target_id'],frozen=request)
        f.bars.append(bar);other=await following(f)
        async with pool.acquire() as c:
            with pytest.raises(ValueError,match='EXECUTION_SCOPE_CHANGED'):
                async with c.transaction():await writer.ledger.fill_order(c,order.order_id,other,previous_close=bar.close)
        assert await pool.fetchval('select count(*) from trading.fills')==0
    finally:await writer.close();await f.repo.close()


async def test_decision_snapshot_cannot_contain_a_later_bar(dispatch_environment,f1_fixture,monkeypatch):
    from platforms.data_hub.application.snapshot_service import SnapshotRequest
    from platforms.data_hub.ports.history_reader import HistoryRead
    from platforms.trading_hub.domain.models import QuoteSnapshot
    f=await financial_account(f1_fixture);pool=await f.repo.pool();seed=f.bars[-1];bar=await following(f)
    try:
        bars=tuple([*f.bars,bar])
        history=HistoryRead(bars,{item.open_time.isoformat():item.revision for item in bars},{'AVAILABLE':len(bars)},'CONTROLLED_LOOKAHEAD_REJECTION')
        snapshot=await f1_fixture.snapshots.create(SnapshotRequest('parquet_replay',bar.instrument_id,bar.timeframe,min_bars=len(bars),max_bars=len(bars)),idempotency_key='reject-lookahead',frozen_history=history)
        quote=QuoteSnapshot('parquet_replay',seed.instrument_id,seed.timeframe,seed.close,seed.close_time,execution_hash(seed.to_dict()))
        body={'bundle_hash':f.body['bundle_hash'],'snapshot_hash':snapshot['snapshot_hash'],'quote':quote.to_dict()}
        with pytest.raises(Exception,match='snapshot or decision identity'):
            await pool.execute('''insert into workflow.paper_targets(target_id,binding_id,snapshot_id,decision_open,decision_close,decision_revision,
                decision_bar_hash,target_exposure,stop_loss_price,take_profit_price,body,body_hash,accepted_at,recorded_at)
                values($1::uuid,$2::uuid,$3::uuid,$4,$5,1,$6,.25,$7,$8,$9::jsonb,$10,$11,$11)''',new_uuid7(),f.binding_id,snapshot['snapshot_id'],
                seed.open_time,seed.close_time,quote.source_hash,seed.close*Decimal('.975'),seed.close*Decimal('1.045'),json.dumps(body),canonical_hash(body),seed.close_time+timedelta(seconds=30))
        assert await pool.fetchval('select count(*) from workflow.paper_targets')==0
    finally:await f.repo.close()


async def test_failure_after_fill_rolls_back_all_financial_effects(dispatch_environment,f1_fixture,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    f=await financial_account(f1_fixture);writer=PaperOrderWriter(dispatch_environment);pool=await f.repo.pool()
    bar=await following(f);target=await accept_target(f,f1_fixture,f.bars[-1],'.25')
    baseline=await pool.fetchval('select count(*) from core.outbox_events')
    try:
        quantity=(Decimal(1000000)*Decimal('.25')/bar.open//100)*100
        intent=OrderIntent(bar.instrument_id,AssetClass.EQUITY,OrderSide.BUY,OrderType.MARKET,quantity,None,None,None,TimeInForce.DAY,target['quote'],'rollback-target')
        request={'workflow_bundle_request':{'binding_id':f.binding_id,'target_id':target['target_id'],
            'execution_open':bar.open_time.isoformat(),'execution_bar_hash':execution_hash(bar.to_dict())}}
        async with pool.acquire() as c:
            with pytest.raises(RuntimeError,match='CONTROLLED_AFTER_FILL'):
                async with c.transaction():
                    order=await writer.accept(c,intent,account_id=f.account_id,source_type='QUANT_STRATEGY',source_id=target['target_id'],frozen=request)
                    assert (await writer.ledger.fill_order(c,order.order_id,bar,previous_close=f.bars[-1].close))['receipt']['fill_id']
                    raise RuntimeError('CONTROLLED_AFTER_FILL')
        for table in ('trading.orders','trading.order_intents','trading.fills','trading.positions','trading.position_lots'):
            assert await pool.fetchval('select count(*) from '+table)==0
        assert await pool.fetchval('select available_cash from trading.account_balances where account_id=$1::uuid',f.account_id)==Decimal(1000000)
        assert await pool.fetchval('select count(*) from core.outbox_events')==baseline
    finally:await writer.close();await f.repo.close()
