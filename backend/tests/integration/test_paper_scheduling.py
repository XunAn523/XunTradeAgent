import asyncio
from dataclasses import replace
from decimal import Decimal as D
import json
from uuid import uuid4

import pytest

from platforms.data_hub.domain.data_use import DataUseDeniedError
from platforms.shared.kernel.errors import TradingOrderValidationError
from platforms.trading_hub.adapters.brokers.paper.postgres_broker import PostgresPaperBroker
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from platforms.trading_hub.domain.execution_contracts import execution_hash
from platforms.trading_hub.domain.models import TimeInForce,OrderSide
from tests.paper_ledger_support import ACCOUNT,versioned_order
from tests.integration.test_paper_fact_scope import intent


@pytest.mark.integration
async def test_persistent_submission_freezes_inputs_and_never_backdates_acceptance(fresh_database_url,paper_market):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    broker=PostgresPaperBroker(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    try:
        await matcher.match_closed_bar(paper_market.previous)
        order=await broker.submit(intent())
        row=await matcher.ledger.order(connection,order.order_id)
        config,context=matcher.ledger.configuration(row)
        assert row['submitted_at']>paper_market.current.close_time and config.version==order.execution_version
        assert context['calendar_id']=='CONTROLLED_PAPER' and context['data_use']['allowed_uses']
        assert await matcher.match_closed_bar(paper_market.current)==0
        assert (await broker.list_orders())[0].status.value=='ACCEPTED'
        assert await connection.fetchval('select count(*) from trading.fills')==0
        assert await matcher.match_closed_bar(paper_market.current)==0
        with pytest.raises(ValueError,match='IDENTITY_CONFLICT'):
            await matcher.match_closed_bar(replace(paper_market.current,revision=2))
        now=await connection.fetchval('select clock_timestamp()')
        assert row['submitted_at']<=now
    finally:
        await broker.close(); await matcher.close(); await connection.close()


@pytest.mark.integration
async def test_scheduler_uses_verified_predecessor_and_keeps_gtc_fee_progress(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    broker=PostgresPaperBroker(fresh_database_url)
    bars=f1_fixture.bars
    try:
        await matcher.match_closed_bar(bars[0])
        order=await versioned_order(fresh_database_url,connection,bars[0],quantity='300',tif=TimeInForce.GTC)
        for current in bars[1:4]:
            assert await matcher.match_closed_bar(replace(current,volume=D('2000')))==1
        rows=await broker.list_orders()
        assert rows[0].order_id==order.order_id and rows[0].filled_quantity==300 and rows[0].total_fees==5
        assert await connection.fetchval('select count(*) from trading.paper_market_bars')==4
        assert await connection.fetchval('select count(*) from trading.paper_execution_decisions')==3
        assert sum(await asyncio.gather(*(matcher.match_closed_bar(replace(bars[3],volume=D('2000'))) for _ in range(10))))==0
        assert await connection.fetchval('select count(*) from trading.fills')==3
    finally:
        await broker.close(); await matcher.close(); await connection.close()


@pytest.mark.integration
@pytest.mark.parametrize('missing',['bootstrap','session_gap','source_version'])
async def test_missing_verified_previous_close_never_invents_a_fill(fresh_database_url,f1_fixture,missing):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    bars=f1_fixture.bars
    try:
        index=2 if missing=='session_gap' else 1
        if missing!='bootstrap':
            await matcher.match_closed_bar(bars[0])
        current=bars[index]
        if missing=='source_version':
            current=replace(current,source=replace(current.source,transformer_version='fixture-canonical-v2'))
        day=await versioned_order(fresh_database_url,connection,bars[0])
        gtc=await versioned_order(fresh_database_url,connection,bars[0],tif=TimeInForce.GTC)
        assert await matcher.match_closed_bar(current)==0
        rows=await connection.fetch('select status from trading.orders order by submitted_at,order_id')
        assert {row['status'] for row in rows}=={'CANCELLED','ACCEPTED'}
        receipts=await connection.fetch('select receipt from trading.paper_execution_decisions')
        assert all(json.loads(row['receipt'])['reason']=='PREVIOUS_CLOSE_REQUIRED' for row in receipts)
        following=replace(bars[index+1],source=current.source)
        assert await matcher.match_closed_bar(following)==1
        assert await connection.fetchval('select order_id::text from trading.fills')==gtc.order_id
        assert day.order_id!=gtc.order_id
    finally:
        await matcher.close(); await connection.close()


@pytest.mark.integration
async def test_protection_owns_its_lots_cancels_entry_remainder_and_blocks_same_bar_reentry(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    bars=f1_fixture.bars
    try:
        await matcher.match_closed_bar(bars[0])
        await versioned_order(fresh_database_url,connection,bars[0])
        await matcher.match_closed_bar(bars[1])
        protected=await versioned_order(fresh_database_url,connection,bars[1],quantity='300',tif=TimeInForce.GTC,stop='9.9',take='10.4')
        entry=replace(bars[2],high=D('10.5'),low=D('9.8'),volume=D('2000'))
        assert await matcher.match_closed_bar(entry)==1
        assert await connection.fetchval('select state from trading.protective_exit_rules')=='V1_ACTIVE'
        assert await connection.fetchval("select count(*) from trading.protective_exit_rules where state='ACTIVE'")==0
        # A new active fee revision cannot reinterpret existing protection.
        rules=json.loads(await connection.fetchval('select rules from trading.paper_execution_profiles where revision=1'))
        rules['minimum_commission']='9'
        await connection.execute("update trading.paper_execution_profiles set state='REVOKED' where revision=1")
        await connection.execute("insert into trading.paper_execution_profiles(account_id,revision,rules,state) values($1::uuid,2,$2::jsonb,'ACTIVE')",ACCOUNT,json.dumps(rules))
        pending=await versioned_order(fresh_database_url,connection,bars[2])
        trigger=replace(bars[3],open=D('10'),high=D('10.5'),low=D('9.8'),close=D('10'),volume=D('2000'))
        # Revoking new order permission must not disable existing protection.
        await connection.execute("update market.data_profiles set allow_order_intent=false where provider_id='parquet_replay'")
        assert await matcher.match_closed_bar(trigger)==1
        assert await connection.fetchval('select net_quantity from trading.positions')==100
        assert await connection.fetchval('select status from trading.orders where order_id=$1::uuid',protected.order_id)=='CANCELLED'
        assert await connection.fetchval('select status from trading.orders where order_id=$1::uuid',pending.order_id)=='CANCELLED'
        rule=await connection.fetchrow('select * from trading.protective_exit_rules')
        assert rule['state']=='TRIGGERED' and rule['remaining_quantity']==0 and rule['triggered_by']=='STOP_LOSS'
        sold=await connection.fetchrow("""select f.*,i.quote_snapshot,i.execution_context from trading.fills f
            join trading.orders o using(order_id) join trading.order_intents i using(order_intent_id) where i.source_type='PROTECTION'""")
        assert sold['quantity']==100 and sold['price']==D('9.89') and sold['fee']==D('5.49')
        assert sold['execution_at'] is None and sold['execution_timing']=='INTRABAR_UNORDERED'
        assert json.loads(sold['quote_snapshot'])['observed_at']==trigger.close_time.isoformat()
        assert json.loads(sold['execution_context'])['protection']['origin_order_id']==protected.order_id
        assert await connection.fetchval("select execution_profile_revision from trading.order_intents where source_type='PROTECTION'")==1
        assert await connection.fetchval('select execution_profile_revision from trading.order_intents i join trading.orders o using(order_intent_id) where order_id=$1::uuid',pending.order_id)==2
        assert await matcher.match_closed_bar(trigger)==0
        assert await connection.fetchval("select count(*) from trading.order_intents where source_type='PROTECTION'")==1
    finally:
        await matcher.close(); await connection.close()


@pytest.mark.integration
async def test_protective_partial_exit_keeps_one_owned_order_and_one_minimum_fee(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    bars=f1_fixture.bars
    try:
        await matcher.match_closed_bar(bars[0])
        await versioned_order(fresh_database_url,connection,bars[0],quantity='300',stop='9.9')
        assert await matcher.match_closed_bar(bars[1])==1
        trigger=replace(bars[2],open=D('10'),high=D('10.5'),low=D('9.8'),close=D('10'),volume=D('2000'))
        for index,current in enumerate((trigger,replace(bars[3],volume=D('2000')),replace(bars[4],volume=D('2000')))):
            assert await matcher.match_closed_bar(current)==1
            assert await matcher.match_closed_bar(current)==0
            rule=await connection.fetchrow('select * from trading.protective_exit_rules')
            assert rule['remaining_quantity']==200-100*index
            assert rule['state']==('TRIGGERED' if index==2 else 'EXIT_PENDING')
        assert await connection.fetchval("select count(*) from trading.order_intents where source_type='PROTECTION'")==1
        progress=await connection.fetchrow('select * from trading.paper_order_progress where order_id=$1::uuid',rule['exit_order_id'])
        assert progress['filled_quantity']==300 and progress['cumulative_commission']==5 and progress['cumulative_tax']==D('1.52')
        assert await connection.fetchval('select sum(fee) from trading.fills')==D('11.52')
        assert await connection.fetchval('select net_quantity from trading.positions')==0
    finally:
        await matcher.close(); await connection.close()


@pytest.mark.integration
async def test_legacy_open_order_is_readable_and_cancelled_once_before_new_acceptance(fresh_database_url,paper_market):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    broker=PostgresPaperBroker(fresh_database_url)
    try:
        original=await broker.submit(intent())
        legacy_intent,legacy_order=str(uuid4()),str(uuid4())
        await connection.execute("""insert into trading.order_intents(order_intent_id,tenant_id,account_id,client_order_id,source_type,
            instrument_id,side,order_type,quantity,time_in_force,quote_snapshot,state)
            select $1::uuid,tenant_id,account_id,'historical-open','MANUAL',instrument_id,side,order_type,quantity,
                time_in_force,quote_snapshot,state from trading.order_intents limit 1""",legacy_intent)
        await connection.execute("insert into trading.orders(order_id,order_intent_id,broker_id,status,submitted_at) values($1::uuid,$2::uuid,'paper_simulator','ACCEPTED',clock_timestamp())",legacy_order,legacy_intent)
        assert len(await broker.list_orders())==2
        with pytest.raises(TradingOrderValidationError,match='historical'):
            await broker.submit(intent())
        first=await broker.cancel(legacy_order)
        second=await broker.cancel(legacy_order)
        assert first.status==second.status and second.status.value=='CANCELLED'
        assert await connection.fetchval('select count(*) from trading.order_events where order_id=$1::uuid',legacy_order)==1
        assert (await broker.submit(intent())).execution_version=='cash-equity-execution-v1'
        await connection.execute("update market.data_profiles set allow_paper=false,allow_order_intent=false")
        assert (await broker.cancel(original.order_id)).status.value=='CANCELLED'
        assert len(await broker.list_orders())==3
    finally:
        await broker.close(); await connection.close()


@pytest.mark.integration
async def test_sell_fee_shortfall_records_rejection_without_stalling_market_cursor(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    bars=f1_fixture.bars
    try:
        # Deliberately expensive controlled fee policy, never a broker tariff.
        await connection.execute("update trading.paper_execution_profiles set rules=jsonb_set(rules,'{minimum_commission}','\"2000\"')")
        await matcher.match_closed_bar(bars[0])
        await versioned_order(fresh_database_url,connection,bars[0])
        await matcher.match_closed_bar(bars[1])
        cash=await connection.fetchval('select available_cash from trading.account_balances')
        await connection.execute("""insert into trading.cash_ledger_entries(entry_id,account_id,currency,entry_type,amount,
            reference_type,reference_id,occurred_at) values($1::uuid,$2::uuid,'CNY','WITHDRAWAL',$3,'CONTROLLED_FIXTURE','withdrawal',clock_timestamp())""",str(uuid4()),ACCOUNT,-cash)
        await connection.execute('update trading.account_balances set available_cash=0')
        sold=await versioned_order(fresh_database_url,connection,bars[1],side=OrderSide.SELL)
        assert await matcher.match_closed_bar(bars[2])==0
        receipt=json.loads(await connection.fetchval('select receipt from trading.paper_execution_decisions where order_id=$1::uuid',sold.order_id))
        assert receipt['reason']=='INSUFFICIENT_CASH_FOR_SELL_FEES' and receipt['state']=='CANCELLED'
        assert await connection.fetchval('select count(*) from trading.paper_market_bars')==3
        assert await connection.fetchval('select available_cash from trading.account_balances')==0
        assert await connection.fetchval('select net_quantity from trading.positions')==100
    finally:
        await matcher.close(); await connection.close()


@pytest.mark.integration
async def test_fee_progress_reconciliation_uses_each_fills_frozen_cash_rounding(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    bars=f1_fixture.bars
    try:
        await connection.execute("update trading.paper_execution_profiles set rules=jsonb_set(rules,'{cash_precision}','\"0.03\"')")
        await matcher.match_closed_bar(bars[0])
        await versioned_order(fresh_database_url,connection,bars[0],quantity='200',tif=TimeInForce.GTC)
        for current in bars[1:3]:
            assert await matcher.match_closed_bar(replace(current,volume=D('2000')))==1
        progress=await connection.fetchrow('select * from trading.paper_order_progress')
        assert progress['cumulative_notional']==D('2025.99') and progress['cumulative_commission']==D('5.01')
        assert await connection.fetchval('select available_cash from trading.account_balances')==D('997969.00')
        assert await connection.fetchval('select sum(amount) from trading.cash_ledger_entries')==D('997969.00')
    finally:
        await matcher.close(); await connection.close()
