"""Real policy commands preserve existing-order management during a pause."""
from decimal import Decimal

import pytest

from tests.integration.test_paper_strategy_routing import routing,incoming,bindings
from tests.integration.test_factor_library import mined
from tests.paper_pipeline_policy_faults import PaperPolicyFault,prepare_independent_revision


@pytest.mark.integration
@pytest.mark.parametrize('mode',['paused-strategy','paused-binding','revoked-research'])
async def test_policy_fault_blocks_only_new_execution_and_resumes_next_bar(routing,mode,tmp_path):
    r=routing
    fault=PaperPolicyFault(mode,connection=r.connection,broker='127.0.0.1:19094',directory=tmp_path,
        bars=r.bars,facts=r.reader,seed_bars=[],binding=r.binding,authoring=r.authoring,bindings=r.service,library=None)
    for index,bar in enumerate(r.bars):
        await fault.before_bar(index)
        assert (await r.processor.process(incoming(bar,index)))['state']=='SUCCEEDED'
        await fault.after_bar(index)
        await r.stamp()
    assert await r.connection.fetchval('select count(*) from trading.orders')==2
    assert await r.connection.fetchval('select count(*) from trading.fills')==3
    assert await r.connection.fetchval('select net_quantity from trading.positions')==9900
    assert await r.connection.fetchval('select available_cash from trading.account_balances')==Decimal('801832.97')
    assert await r.connection.fetchval('select count(*) from strategy.paper_signal_runs')==(4 if mode=='revoked-research' else 3)


@pytest.mark.integration
async def test_new_factor_revision_uses_genuinely_disjoint_earlier_study_and_preserves_original(mined,f1_fixture,fresh_database_url):
    import asyncpg
    library,_,_,_,original=mined
    connection=await asyncpg.connect(fresh_database_url)
    try:
        await library.publish(original,'original-before-disjoint-study')
        _,proof=await library.load_reference(str(original.factor_id),original.revision)
        new=await prepare_independent_revision(mined,f1_fixture,connection)
        assert (await library.publish(new,'new-independent-study-publication'))['factor_revision']==2
        _,unchanged=await library.load_reference(str(original.factor_id),original.revision)
        assert unchanged==proof
        assert await connection.fetchval('select count(*) from factor.mining_runs')==2
    finally:await connection.close()
