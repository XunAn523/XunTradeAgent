"""Verify exact sparse cosine search using a migrated test database."""
import asyncpg
import pytest

from platforms.agent_trading_hub.adapters.repositories.chat_knowledge import publish, search
from platforms.agent_trading_hub.application import chat_knowledge as kb


CASES = {
    "两条工作流有什么区别": "routes",
    "F2面板需要什么数据": "pit",
    "资金曲线回撤如何优化": "attribution",
    "成交 Tick 和报价 Tick 有什么区别？": "tick",
    "数据中台怎么采集": "delivery",
    "如何避免未来函数": "pit",
    "开仓和平仓": "roles",
    "多因子合成和策略回测有什么区别": "compose",
    "回测结果怎么做归因": "attribution",
    "如何避免过拟合": "holdout",
    "工作流 A 收盘后如何迭代": "workflow-a",
    "NO_TRADE是什么意思": "workflow-b",
    "什么是Paper": "paper",
    "闭环验收为什么还在等待": "close",
    "Kafka 积压后怎么恢复": "recovery",
}


async def check_search(pool):
    for question, expected in CASES.items():
        results = await search(pool, question)
        assert results and results[0][0] == expected, (question, results)
        assert len(results) <= kb.TOP_K
        assert all(kb.MIN_SCORE <= score <= 1.00001 for _, score in results)
    for question in ["火星有没有海", "如何做意大利面", "我想了解中国历史", ""]:
        assert await search(pool, question) == []


@pytest.mark.integration
async def test_handbook_index_is_atomic_repeatable_and_versioned(fresh_database_url):
    async with asyncpg.create_pool(fresh_database_url, min_size=1, max_size=2) as pool:
        with pytest.raises(RuntimeError, match="not published"):
            await search(pool, "成交 Tick")
        async with pool.acquire() as conn:
            assert await publish(conn)
            assert not await publish(conn)
        await check_search(pool)
