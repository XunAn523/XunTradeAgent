from dataclasses import replace
from decimal import Decimal as D
import json

import pytest

from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from platforms.trading_hub.domain.backtest import replay
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from tests.paper_ledger_support import versioned_order


@pytest.mark.integration
async def test_original_research_and_production_paper_agree_on_same_bar_protection_and_costs(fresh_database_url,f1_fixture):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    matcher=PostgresPaperMatchingService(fresh_database_url)
    rows=f1_fixture.bars[:3]
    rows[1]=replace(rows[1],high=D('10.5'),low=D('9.8'))
    rows[2]=replace(rows[2],open=D('10'),high=D('10.5'),low=D('9.8'),close=D('10'))
    expected=replay(tuple(row.to_dict() for row in rows),[.0031,.0031,None],config=ExecutionConfig(),
        expected_opens=[row.open_time.isoformat() for row in rows],stop_loss='9.9',take_profit='10.4')
    try:
        await matcher.match_closed_bar(rows[0])
        await versioned_order(fresh_database_url,connection,rows[0],quantity='300',stop='9.9',take='10.4')
        assert await matcher.match_closed_bar(rows[1])==1
        assert await connection.fetchval('select state from trading.protective_exit_rules')=='V1_ACTIVE'
        assert await matcher.match_closed_bar(rows[2])==1
        actual=[json.loads(row['receipt']) for row in await connection.fetch('select receipt from trading.paper_execution_decisions order by open_time')]
        for one,two in zip(actual,expected['trades'],strict=True):
            assert one['side']==two['side'] and one['timing']==two['timing'] and one['execution_at']==two['execution_at']
            keys=('quantity','price','notional','fees','cash_before','cash_after','quantity_before','quantity_after','available_after')
            assert {key:D(one[key]) for key in keys}=={key:D(two[key]) for key in keys}
        assert actual[1]['reason']==expected['trades'][1]['reason']=='STOP_LOSS'
        assert await connection.fetchval('select available_cash from trading.account_balances')==D(expected['final_cash'])==D('999928.52')
        assert await connection.fetchval('select sum(amount) from trading.cash_ledger_entries')==D('999928.52')
        assert await connection.fetchval('select sum(fee) from trading.fills')==D('11.48')
    finally:
        await matcher.close(); await connection.close()
