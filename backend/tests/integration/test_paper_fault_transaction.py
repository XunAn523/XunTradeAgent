"""Prove the SQL fault sits after financial writes and rolls back atomically."""
import asyncio
from contextlib import AsyncExitStack,suppress

import pytest

from tests.integration.test_paper_strategy_routing import routing,incoming,bindings
from tests.paper_pipeline_faults import PaperPipelineFault
from tests.paper_pipeline_evidence import financial_state


@pytest.mark.integration
async def test_before_commit_fault_is_observable_and_preserves_exact_financial_state(routing,fresh_database_url,tmp_path):
    r=routing
    first=await r.processor.process(incoming(r.bars[0]))
    assert first['state']=='SUCCEEDED'
    await r.stamp()
    async with AsyncExitStack() as cleanup:
        fault=PaperPipelineFault('before-financial-commit',connection=r.connection,database=fresh_database_url,
            broker='127.0.0.1:19094',directory=tmp_path,launcher=None,plan=None,bars=r.bars,cleanup=cleanup,facts=r.reader)
        await fault.before_bar(1)
        delivery=incoming(r.bars[1],1)
        task=asyncio.create_task(r.processor.process(delivery))
        try:
            assert await fault.sleeping_backend()
            assert await financial_state(r.connection)==fault.before_financial
            assert await r.connection.fetchval('select count(*) from trading.fills')==0
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):await task
        await fault.drop_trigger()
        assert await financial_state(r.connection)==fault.before_financial
        assert (await r.processor.process(delivery))['state']=='SUCCEEDED'
        assert await r.connection.fetchval('select count(*) from trading.fills')==1
        assert (await r.processor.process(delivery))['state']=='SUCCEEDED'
        assert await r.connection.fetchval('select count(*) from trading.fills')==1
