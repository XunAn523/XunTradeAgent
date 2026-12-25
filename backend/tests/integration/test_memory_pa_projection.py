"""Isolated PG/Kafka/CH acceptance, synthetic input, deterministic NO_TRADE only."""
import asyncio
from datetime import timedelta
from uuid import uuid4

from platforms.data_hub.application.range_delivery import RangeDeliveryService
from platforms.workflow_hub.application import memory_pa
from platforms.workflow_hub.application.pa_analysis import PAAnalysis
from platforms.workflow_hub.application.pa_feedback import PAFeedback
from platforms.workflow_hub.application.pa_inputs import PAStart
from tests.integration.test_kafka_dispatch import dispatch_environment, kafka_delivery
from tests.integration.test_pa_data_analysis import ControlledProvider
from tests.integration.test_pa_execution import execution_case


async def test_pa_memory_visibility_and_redaction(execution_case, tmp_path, monkeypatch):
    await run_no_trade(execution_case, tmp_path, monkeypatch)


async def run_no_trade(f, tmp_path, monkeypatch):
    monkeypatch.setenv("ARTIFACT_STORE_ROOT", str(tmp_path / "memory-artifacts"))
    provider = ControlledProvider("NO_TRADE")
    analysis = PAAnalysis(f.pa, provider)
    source = RangeDeliveryService(f.pa.ranges, f.snapshots, analysis.analytics.facts)
    feedback = PAFeedback(f.pa, analysis.analytics, f.execution.writer.ledger)
    pool = f.pool
    marker = "PRIVATE-RESEARCH-OBJECTIVE"
    try:
        request = PAStart(account_id=f.account, instrument_id="EQUITY:CN.SSE:600519", objective=marker)
        created = await f.pa.create_request(request, "pa-memory-controlled", provider.metadata())
        identifier = str(created["request_id"])
        observed_stages = set()

        async def process(grant):
            phase = grant["payload"]["phase"]
            if phase == "DATA":
                return await f.pa.data(grant)
            if phase == "RECONCILIATION":
                return await feedback.execute(grant)
            assert phase in {"DIAGNOSIS", "DECISION"}
            done = await analysis.execute(grant)
            if phase == "DIAGNOSIS":
                from apps.api.src.workflow_overview import overview
                dashboard = await overview(pool, quant=True, pa=True)
                stage = dashboard["flows"][1]["stage"]
                assert stage == ("DECISION" if done else "DIAGNOSIS")
                observed_stages.add(stage)
            return done

        handlers = {"pa-workflow": process, "market-background": source.execute,
                    "projection": analysis.analytics.project}
        async with asyncio.timeout(120):
            while True:
                published = await pool.fetchval(
                    """select p.published_at from pa.reconciliations f
                       join core.analytics_projections p using(projection_id)
                       where f.run_id=$1::uuid and p.state='READY'""", identifier)
                if published:
                    break
                await f.pa.recover_due()
                job = await pool.fetchrow(
                    """select kind,dispatch_id from core.dispatch_tasks
                       where state in ('PENDING','WAITING') and eligible_at <= clock_timestamp()
                         and kind=any($1::text[]) order by created_at limit 1""", list(handlers))
                if not job:
                    await asyncio.sleep(.05)
                    continue
                worker, record = await kafka_delivery(
                    f.pa.database_url, job["kind"], str(job["dispatch_id"]), handlers[job["kind"]])
                try:
                    await worker.process(record)
                finally:
                    await worker.repository.close()

        now = await pool.fetchval("select clock_timestamp()")
        facts = await memory_pa.collect(pool, identifier, now)
        from apps.api.src.review_memory import review
        sources = await review(pool, "PA", identifier, "诊断与决策")
        assert sources[0]["source"] == "PA · 运行状态"
        assert "观望" in sources[0]["summary"] and "不计作" in sources[0]["summary"]
        assert "不能据此认定已平仓" in facts[-1]["text"]
        assert {s["kind"] for s in sources[1:]} == {"policy", "decision", "diagnosis", "reconciliation"}
        assert marker not in str(sources)
        assert not await review(pool, "A", identifier, "复盘")
        assert [item["kind"] for item in facts] == ["policy", "diagnosis", "decision", "reconciliation"]
        assert all(item["observed_at"] <= now and item["path"] == "/research" for item in facts)
        assert all("替身" in item["text"] for item in facts[1:3])
        assert "NO_TRADE" in facts[2]["text"]
        assert observed_stages == {"DIAGNOSIS", "DECISION"}
        assert all(value not in str(facts) for value in (
            marker, f.account, "account_context", "cash", "quantity", "order_id", "prompt_version",
            "持仓", "订单", "账户", "entry_price", "trade_action", "model_configuration_hash",
        ))
        assert facts == await memory_pa.collect(pool, identifier, now)
        step = timedelta(microseconds=1)
        assert not await memory_pa.collect(pool, identifier, facts[0]["observed_at"] - step)
        for index, stage in enumerate(("DIAGNOSIS", "DECISION"), 1):
            ready = await pool.fetchval(
                """select p.published_at from pa.stage_results s
                   join core.analytics_projections p using(projection_id)
                   where s.run_id=$1::uuid and s.stage=$2""", identifier, stage)
            assert facts[index]["observed_at"] >= ready
            assert await memory_pa.collect(pool, identifier, ready - step) == facts[:index]
        assert facts[-1]["observed_at"] >= published
        assert await memory_pa.collect(pool, identifier, published - step) == facts[:-1]
        assert not await memory_pa.collect(pool, str(uuid4()), now)
        with monkeypatch.context() as changed:
            changed.setattr(memory_pa, "LOCAL_TENANT_ID", str(uuid4()))
            assert not await memory_pa.collect(pool, identifier, now)
        assert provider.calls == ["DIAGNOSIS", "DECISION"]
        assert not await pool.fetchval("select count(*) from pa.model_calls")
        assert not await pool.fetchval("select count(*) from trading.orders")
        return identifier
    finally:
        await source.close()
        await analysis.close()
