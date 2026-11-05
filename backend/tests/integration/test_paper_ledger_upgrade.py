from pathlib import Path
from uuid import uuid4

import pytest

from platforms.trading_hub.application.paper_ledger import PostgresPaperLedger
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from tests.paper_ledger_support import ACCOUNT


@pytest.mark.integration
@pytest.mark.parametrize('fresh_database_url',['0032'],indirect=True)
async def test_upgrade_preserves_legacy_cash_orders_lots_and_is_repeatable(fresh_database_url):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    ledger=PostgresPaperLedger(fresh_database_url)
    intent,order,fill,lot=(str(uuid4()) for _ in range(4))
    try:
        # Historical state deliberately has no execution version or request hash.
        await connection.execute("""insert into trading.order_intents(order_intent_id,tenant_id,account_id,
            client_order_id,source_type,instrument_id,side,order_type,quantity,time_in_force,quote_snapshot,state)
            values($1::uuid,$2::uuid,$3::uuid,'historical','MANUAL','EQUITY:CN.SSE:600519','BUY','MARKET',100,'DAY','{}','ACCEPTED')""",intent,LOCAL_TENANT_ID,ACCOUNT)
        await connection.execute("insert into trading.orders(order_id,order_intent_id,broker_id,status,submitted_at) values($1::uuid,$2::uuid,'paper_simulator','FILLED','2025-01-02')",order,intent)
        await connection.execute("""insert into trading.fills(fill_id,order_id,instrument_id,quantity,price,fee,currency,market_revision,filled_at)
            values($1::uuid,$2::uuid,'EQUITY:CN.SSE:600519',100,10,0,'CNY',1,'2025-01-03')""",fill,order)
        await connection.execute("insert into trading.positions(account_id,instrument_id,net_quantity,average_open_price) values($1::uuid,'EQUITY:CN.SSE:600519',100,10)",ACCOUNT)
        await connection.execute("""insert into trading.position_lots(lot_id,account_id,instrument_id,open_fill_id,remaining_quantity,open_price,opened_at,side)
            values($1::uuid,$2::uuid,'EQUITY:CN.SSE:600519',$3::uuid,100,10,'2025-01-03','BUY')""",lot,ACCOUNT,fill)
        await connection.execute("update trading.account_balances set available_cash=999000 where account_id=$1::uuid and currency='CNY'",ACCOUNT)
        await connection.execute("""insert into trading.cash_ledger_entries(entry_id,account_id,currency,entry_type,amount,reference_type,reference_id,occurred_at)
            values($1::uuid,$2::uuid,'CNY','FILL',-1000,'FILL',$3,'2025-01-03')""",str(uuid4()),ACCOUNT,fill)
        migration=(Path(__file__).resolve().parents[2]/'migrations/0033_paper_execution_ledger.sql').read_text(encoding='utf-8')
        for _ in range(2):
            await connection.execute(migration)
            assert await connection.fetchval('select available_cash from trading.account_balances')==999000
            assert await connection.fetchval('select sum(amount) from trading.cash_ledger_entries')==999000
            assert await connection.fetchval("select count(*) from trading.cash_ledger_entries where reference_type='ACCOUNT_OPENING'")==1
            assert await connection.fetchval('select execution_session from trading.position_lots') is None
            original=await ledger.order(connection,order)
            assert original['execution_config'] is None and original['request_hash'] is None and original['status']=='FILLED'
            with pytest.raises(ValueError,match='UNVERSIONED_ORDER'):
                ledger.configuration(original)
        assert await connection.fetchval('select count(*) from trading.fills')==1
        assert await connection.fetchval('select net_quantity from trading.positions')==100
    finally:
        await ledger.close()
        await connection.close()
