import asyncpg

from apps.api.src.workflow_overview import overview
from platforms.agent_trading_hub.adapters.repositories.chat_knowledge import publish
from platforms.agent_trading_hub.application.chat_knowledge import HANDBOOK
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.domain.contracts import WorkflowRequest


async def test_latest_current_tenant_activity_and_empty_pa(fresh_database_url):
    async with asyncpg.create_pool(fresh_database_url, min_size=1, max_size=2) as pool:
        result = await overview(pool, quant=True, pa=True)
        assert [s["state"] for s in result["flows"]] == ["NO_RUN", "NO_RUN"]
        assert not result["knowledge"]["ready"]
        async with pool.acquire() as conn:
            await publish(conn)
        repo = WorkflowRepository(fresh_database_url)
        try:
            item = await repo.create(WorkflowRequest(instrument_id="EQUITY:CN.SSE:600519"),
                                     "controlled-overview")
        finally:
            await repo.close()
        result = await overview(pool, quant=True, pa=True)
        assert result["knowledge"]["chunks"] == len(HANDBOOK)
        a, b = result["flows"]
        assert str(a["run_id"]) == str(item["run_id"])
        assert a["stage"] == "DATA_CHECK" and b["run_id"] is None
        assert not ({"account_id", "request", "tenant_id", "budget"} & a.keys())
