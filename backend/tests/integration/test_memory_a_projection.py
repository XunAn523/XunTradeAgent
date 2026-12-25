"""Controlled pipeline only. Uses the isolated PG/Kafka/CH fixture."""
from datetime import timedelta
from uuid import uuid4

from platforms.workflow_hub.application import memory_a
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.workflow_support import pump_until, technical_pipeline


async def test_memory_a_observes_only_accepted_scoped_receipts(dispatch_environment, tmp_path, monkeypatch):
    monkeypatch.setenv("WORKFLOW_A_ENABLED", "1")
    monkeypatch.setenv("WORKFLOW_PAPER_ENABLED", "1")
    monkeypatch.setenv("EXECUTION_MODE", "paper")
    monkeypatch.setenv("ARTIFACT_LOCAL_DIR", str(tmp_path / "objects"))
    monkeypatch.setenv("WORKFLOW_COMPUTE_DIR", str(tmp_path / "compute"))
    async with technical_pipeline(dispatch_environment, tmp_path) as fixture:
        await pump_until(fixture, "PAPER_RUNNING")
        pool = await fixture.repo.pool()
        run_id = str(fixture.run["run_id"])
        now = await pool.fetchval("select clock_timestamp()")
        before = await pool.fetchrow("select * from workflow.model_grants")
        docs = await memory_a.collect(pool, run_id, now)
        from apps.api.src.review_memory import review
        sources = await review(pool, "A", run_id, "如何做回测归因")
        assert sources[0]["source"] == "A · 运行状态"
        assert sources[1]["kind"] == "attribution"
        assert {s["kind"] for s in sources[1:]} == {"factor", "combination", "attribution"}
        assert not await review(pool, "PA", run_id, "复盘")
        assert [doc["kind"] for doc in docs] == ["factor", "combination", "attribution"]
        assert "冻结" in docs[-1]["text"] and "通过两段" in docs[-1]["text"]
        assert all(doc["observed_at"] <= now for doc in docs)
        assert not any(word in str(docs) for word in ("formula", "hypothesis", "holdout", "INDEPENDENT", "订单", "账户"))
        assert docs == await memory_a.collect(pool, run_id, now)
        assert not await memory_a.collect(pool, run_id, docs[0]["observed_at"] - timedelta(microseconds=1))
        assert await memory_a.collect(pool, run_id, docs[0]["observed_at"]) == docs[:1]
        assert not await memory_a.collect(pool, str(uuid4()), now)
        published = await pool.fetchval(
            """select p.published_at from workflow.research_results r
               join core.analytics_projections p using(projection_id)
               where r.run_id=$1::uuid and r.kind='BUNDLE_BACKTEST' and r.generation=0""", run_id
        )
        assert await memory_a.collect(pool, run_id, published - timedelta(microseconds=1)) == docs[:2]
        monkeypatch.setattr(memory_a, "LOCAL_TENANT_ID", str(uuid4()))
        assert not await memory_a.collect(pool, run_id, now)
        assert before == await pool.fetchrow("select * from workflow.model_grants")
        assert await pool.fetchval("select count(*) from trading.orders") == 0
