import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal as D

import pytest

from platforms.trading_hub.application.paper_ledger import PostgresPaperLedger
from platforms.trading_hub.domain.backtest import replay
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.trading_hub.domain.models import OrderSide,TimeInForce
from tests.paper_ledger_support import ACCOUNT,versioned_order,funding,fill


@pytest.mark.integration
async def test_paper_transactions_match_original_backtest_cash_fees_and_trades(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    bars=f1_fixture.bars[:3]
    try:
        bought=await versioned_order(fresh_database_url,connection,bars[0])
        one=await fill(ledger,connection,bought,bars[1],bars[0])
        sold=await versioned_order(fresh_database_url,connection,bars[1],side=OrderSide.SELL)
        two=await fill(ledger,connection,sold,bars[2],bars[1])
        reference=replay(tuple(bar.to_dict() for bar in bars),[.0011,0,None],config=ExecutionConfig(),expected_opens=[bar.open_time.isoformat() for bar in bars])
        for actual,expected in zip((one,two),reference['trades'],strict=True):
            assert not actual['replayed']
            assert actual['receipt']['side']==expected['side']
            keys=('quantity','price','notional','fees','cash_before','cash_after','quantity_before','quantity_after','available_after')
            assert {key:D(actual['receipt'][key]) for key in keys}=={key:D(expected[key]) for key in keys}
        assert await connection.fetchval('select available_cash from trading.account_balances')==D('999995.49')
        assert await connection.fetchval('select sum(fee) from trading.fills')==D('10.51')
        assert await connection.fetchval('select sum(amount) from trading.cash_ledger_entries')==D('999995.49')
        repeated=await fill(ledger,connection,bought,bars[1],bars[0])
        assert repeated['replayed'] and repeated['receipt']==one['receipt']
        assert await connection.fetchval('select count(*) from trading.fills')==2
        assert await connection.fetchval('select net_quantity from trading.positions')==0
    finally:
        await ledger.close()
        await connection.close()


@pytest.mark.integration
async def test_same_session_sale_waits_for_registered_next_session(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    bars=f1_fixture.bars
    try:
        bought=await versioned_order(fresh_database_url,connection,bars[0])
        await fill(ledger,connection,bought,bars[1],bars[0])
        sold=await versioned_order(fresh_database_url,connection,bars[0],side=OrderSide.SELL,tif=TimeInForce.GTC)
        blocked=(await fill(ledger,connection,sold,bars[1],bars[0]))['receipt']
        assert blocked['quantity']=='0' and blocked['state']=='ACCEPTED'
        assert await connection.fetchval('select net_quantity from trading.positions')==100
        accepted=(await fill(ledger,connection,sold,bars[2],bars[1]))['receipt']
        assert accepted['quantity']=='100' and accepted['state']=='FILLED'
        assert await connection.fetchval('select net_quantity from trading.positions')==0
    finally:
        await ledger.close()
        await connection.close()


@pytest.mark.integration
async def test_account_volume_cap_is_shared_across_different_orders(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    bars=f1_fixture.bars
    try:
        orders=[await versioned_order(fresh_database_url,connection,bars[0]) for _ in range(2)]
        for order in orders:
            await fill(ledger,connection,order,replace(bars[1],volume=D('2000')),bars[0])
        assert await connection.fetchval('select sum(quantity) from trading.fills')==100
        assert await connection.fetchval('select count(*) from trading.paper_execution_decisions')==2
        assert await connection.fetchval("select count(*) from trading.orders where status='CANCELLED'")==1
    finally:
        await ledger.close()
        await connection.close()


@pytest.mark.integration
@pytest.mark.parametrize('changed',['quantity','config','context','units','session','future','price_band'])
async def test_changed_request_or_unverified_fact_has_no_financial_effect(fresh_database_url,f1_fixture,changed):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    previous,current=f1_fixture.bars[:2]
    try:
        order=await versioned_order(fresh_database_url,connection,previous)
        if changed=='quantity':
            await connection.execute('update trading.order_intents set quantity=200')
        elif changed=='config':
            await connection.execute("update trading.order_intents set execution_config=jsonb_set(execution_config,'{minimum_commission}','\"9\"')")
        elif changed=='context':
            await connection.execute("update trading.order_intents set execution_context=jsonb_set(execution_context,'{calendar_version}','\"unknown\"')")
        elif changed=='units':
            current=replace(current,volume_unit='LOT')
        elif changed=='session':
            current=replace(current,open_time=current.open_time+timedelta(minutes=1))
        elif changed=='future':
            now=await connection.fetchval('select clock_timestamp()')
            current=replace(current,open_time=now+timedelta(days=1),close_time=now+timedelta(days=2))
        else:
            current=replace(current,high=D('20'))
        with pytest.raises(ValueError):
            await fill(ledger,connection,order,current,previous)
        assert await connection.fetchval('select count(*) from trading.fills')==0
        assert await connection.fetchval('select count(*) from trading.paper_execution_decisions')==0
        assert await connection.fetchval('select available_cash from trading.account_balances')==1000000
    finally:
        await ledger.close()
        await connection.close()


@pytest.mark.integration
async def test_gtc_partial_fills_persist_single_commission_and_t_plus_one_lots(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    bars=f1_fixture.bars[:4]
    try:
        await funding(connection,'3056')
        order=await versioned_order(fresh_database_url,connection,bars[0],quantity='300',tif=TimeInForce.GTC)
        receipts=[]
        for index in range(1,4):
            receipts.append((await fill(ledger,connection,order,replace(bars[index],volume=D('2000')),bars[index-1]))['receipt'])
        assert [row['state'] for row in receipts]==['PARTIALLY_FILLED','PARTIALLY_FILLED','FILLED']
        assert [row['quantity'] for row in receipts]==['100','100','100']
        assert [D(row['fees']) for row in receipts]==[D(5),D(0),D(0)]
        assert await connection.fetchval('select available_cash from trading.account_balances')==0
        progress=await connection.fetchrow('select * from trading.paper_order_progress')
        assert progress['filled_quantity']==300 and progress['cumulative_commission']==5 and progress['cumulative_notional']==3051
        assert await connection.fetchval('select count(*) from trading.position_lots where remaining_quantity>0')==3
        assert receipts[-1]['available_after']=='200'
        assert await connection.fetchval('select count(*) from trading.order_events')==4
    finally:
        await ledger.close()
        await connection.close()


@pytest.mark.integration
async def test_day_partial_cancels_remainder_and_never_fills_it_on_later_bar(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    bars=f1_fixture.bars
    try:
        order=await versioned_order(fresh_database_url,connection,bars[0],quantity='300')
        result=await fill(ledger,connection,order,replace(bars[1],volume=D('2000')),bars[0])
        assert result['receipt']['state']=='CANCELLED' and result['receipt']['quantity']=='100'
        assert await connection.fetchval('select count(*) from trading.order_events')==3
        later=await fill(ledger,connection,order,bars[2],bars[1])
        assert later['receipt'] is None and later['reason']=='ORDER_TERMINAL'
        assert await connection.fetchval('select count(*) from trading.fills')==1
    finally:
        await ledger.close()
        await connection.close()


@pytest.mark.integration
async def test_ten_replays_and_two_orders_share_one_cash_and_volume_budget(fresh_database_url,f1_fixture):
    import asyncpg
    pool=await asyncpg.create_pool(fresh_database_url,min_size=1,max_size=4)
    ledger=PostgresPaperLedger(fresh_database_url)
    bars=f1_fixture.bars
    try:
        async with pool.acquire() as connection:
            await funding(connection,'1014')
            orders=[await versioned_order(fresh_database_url,connection,bars[0]) for _ in range(2)]
        async def execute(order):
            async with pool.acquire() as connection:
                return await fill(ledger,connection,order,bars[1],bars[0])
        rows=await asyncio.gather(*(execute(orders[index%2]) for index in range(10)))
        assert sum(not row['replayed'] and row['receipt']['fill_id'] is not None for row in rows)==1
        async with pool.acquire() as connection:
            assert await connection.fetchval('select available_cash from trading.account_balances')==0
            assert await connection.fetchval('select sum(quantity) from trading.fills')==100
            assert await connection.fetchval('select count(*) from trading.paper_execution_decisions')==2
            assert await connection.fetchval('select sum(amount) from trading.cash_ledger_entries')==0
    finally:
        await ledger.close()
        await pool.close()


@pytest.mark.integration
async def test_fill_and_outbox_failure_roll_back_cash_lots_fees_and_receipt(fresh_database_url,f1_fixture,monkeypatch):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    bars=f1_fixture.bars
    order=await versioned_order(fresh_database_url,connection,bars[0])
    original_outbox=await connection.fetchval('select count(*) from core.outbox_events')
    append=ledger.outbox.append
    async def failed(*args,**kwargs):
        await append(*args,**kwargs)
        raise RuntimeError('controlled failure after fill and outbox write')
    monkeypatch.setattr(ledger.outbox,'append',failed)
    try:
        with pytest.raises(RuntimeError,match='controlled failure'):
            await fill(ledger,connection,order,bars[1],bars[0])
        for table in ('fills','positions','position_lots','paper_order_progress','paper_execution_decisions','paper_position_clock'):
            assert await connection.fetchval(f'select count(*) from trading.{table}')==0
        assert await connection.fetchval('select count(*) from core.outbox_events')==original_outbox
        assert await connection.fetchval('select available_cash from trading.account_balances')==1000000
        monkeypatch.setattr(ledger.outbox,'append',append)
        assert (await fill(ledger,connection,order,bars[1],bars[0]))['receipt']['state']=='FILLED'
        assert await connection.fetchval('select count(*) from trading.fills')==1
    finally:
        await ledger.close()
        await connection.close()


@pytest.mark.integration
async def test_average_cost_can_keep_full_precision_across_later_sales(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    bars=f1_fixture.bars
    try:
        for previous,current,qty,side in ((bars[0],bars[1],'100',OrderSide.BUY),(bars[1],bars[2],'200',OrderSide.BUY),(bars[2],bars[3],'100',OrderSide.SELL)):
            order=await versioned_order(fresh_database_url,connection,previous,quantity=qty,side=side)
            assert (await fill(ledger,connection,order,current,previous))['receipt']['state']=='FILLED'
        assert await connection.fetchval('select net_quantity from trading.positions')==200
        assert await connection.fetchval('select realized_pnl from trading.positions')==D('8.67')
        assert await connection.fetchval('select available_cash from trading.account_balances')==D('997964.49')
    finally:
        await ledger.close()
        await connection.close()


@pytest.mark.integration
async def test_revisions_and_older_facts_cannot_apply_to_other_orders(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    bars=f1_fixture.bars
    try:
        first=await versioned_order(fresh_database_url,connection,bars[1])
        assert (await fill(ledger,connection,first,bars[2],bars[1]))['receipt']['state']=='FILLED'
        older=await versioned_order(fresh_database_url,connection,bars[0])
        with pytest.raises(ValueError,match='OUT_OF_ORDER'):
            await fill(ledger,connection,older,bars[1],bars[0])
        revised=await versioned_order(fresh_database_url,connection,bars[1])
        with pytest.raises(ValueError,match='BAR_IDENTITY_CONFLICT'):
            await fill(ledger,connection,revised,replace(bars[2],revision=2),bars[1])
        assert await connection.fetchval('select count(*) from trading.fills')==1
    finally:
        await ledger.close()
        await connection.close()
