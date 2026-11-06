from datetime import timedelta
from decimal import Decimal

import pytest

from tests.integration.test_paper_strategy_routing import routing,bindings,incoming
from tests.paper_pipeline_evidence import exact_json,financial_state
from platforms.trading_hub.domain.execution_contracts import execution_hash


def test_financial_serialization_keeps_more_than_default_decimal_context_precision():
    text='12345678901234567890.1234567890123456789'
    assert exact_json(Decimal(text+'00'))==text
    assert exact_json(Decimal('10000'))=='10000'
    assert exact_json(Decimal('-0.00'))=='0'
    with pytest.raises(TypeError):exact_json(.01)


@pytest.mark.integration
async def test_financial_comparison_detects_fee_and_execution_time_changes_but_not_audit_metadata(routing):
    r=routing
    for index,bar in enumerate(r.bars):
        assert (await r.processor.process(incoming(bar,index)))['state']=='SUCCEEDED'
        await r.stamp()
    original=await financial_state(r.connection)
    assert original['balances'][0]['available_cash']=='801832.97'
    assert len(original['fills'])==3 and [row['remaining_quantity'] for row in original['lots']]==['0','9900']
    assert original['orders'][0]['cumulative_commission']=='60.03'
    assert original['protections']==[]
    digest=execution_hash(original)
    transaction=r.connection.transaction();await transaction.start()
    try:
        await r.connection.execute("update trading.orders set updated_at=clock_timestamp()+interval '1 day'")
        assert execution_hash(await financial_state(r.connection))==digest
        fill=await r.connection.fetchval('select fill_id from trading.fills order by execution_bar_open limit 1')
        await r.connection.execute('update trading.fills set fee=fee+.01 where fill_id=$1',fill)
        changed=await financial_state(r.connection)
        assert changed['balances']==original['balances'] and execution_hash(changed)!=digest
        await r.connection.execute('update trading.fills set fee=fee-.01,execution_at=execution_at+$2 where fill_id=$1',fill,timedelta(microseconds=1))
        assert execution_hash(await financial_state(r.connection))!=digest
    finally:await transaction.rollback()
    assert execution_hash(await financial_state(r.connection))==digest
