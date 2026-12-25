"""One isolated PG database, one synthetic market, separate A and PA accounts."""
from types import SimpleNamespace

from apps.api.src.review_memory import review
from apps.api.src.workflow_overview import overview
from platforms.data_hub.domain.instrument import AssetClass
from platforms.workflow_hub.application.loop_acceptance import LoopAcceptance
from platforms.workflow_hub.application.pa_accounts import provision
from platforms.workflow_hub.application.pa_execution import PAExecution
from platforms.workflow_hub.application.pa_inputs import PAInputs
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.integration.test_memory_pa_projection import run_no_trade
from tests.workflow_support import pump_until, technical_pipeline


async def test_dual_observer_waits_without_manufacturing_live_evidence(
        dispatch_environment, tmp_path, monkeypatch, record_property):
    for key, value in {
        "WORKFLOW_A_ENABLED": "1", "WORKFLOW_PAPER_ENABLED": "1", "EXECUTION_MODE": "paper",
        "ARTIFACT_LOCAL_DIR": str(tmp_path / "objects"), "WORKFLOW_COMPUTE_DIR": str(tmp_path / "compute"),
    }.items():
        monkeypatch.setenv(key, value)
    async with technical_pipeline(dispatch_environment, tmp_path) as a:
        await pump_until(a, "PAPER_RUNNING")
        a_id = str(a.run["run_id"])
        pool = await a.repo.pool()
        inputs = PAInputs(dispatch_environment, a.snapshots)
        execution = PAExecution(inputs, a.results.analytics.facts)
        observer = LoopAcceptance(dispatch_environment)
        try:
            pa_account = await provision(inputs, "EQUITY:CN.SSE:600519", "dual-controlled-pa")
            await a.results.analytics.facts.append_bar_revisions(asset_class=AssetClass.EQUITY, bars=a.bars)
            pa = SimpleNamespace(pa=inputs, snapshots=a.snapshots, pool=pool, account=pa_account, execution=execution)
            pa_id = await run_no_trade(pa, tmp_path, monkeypatch)
            a_account = await pool.fetchval(
                "select account_id from workflow.paper_bindings where run_id=$1::uuid", a_id)
            assert a_account and str(a_account) != str(pa_account)
            dashboard = await overview(pool, quant=True, pa=True)
            assert [str(item["run_id"]) for item in dashboard["flows"]] == [a_id, pa_id]
            assert dashboard["environment"] == "PAPER" and not dashboard["live_supported"]
            assert not await review(pool, "PA", a_id, "复盘")
            assert not await review(pool, "A", pa_id, "复盘")
            assert {s.get("kind") for s in await review(pool, "A", a_id, "复盘")} >= {
                "factor", "combination", "attribution"}
            assert {s.get("kind") for s in await review(pool, "PA", pa_id, "复盘")} >= {
                "decision", "diagnosis", "policy", "reconciliation"}
            calls = a.provider.calls
            budgets = await pool.fetch("select * from workflow.model_grants order by grant_id")
            for _ in range(2):
                result = await observer.inspect(a_id, pa_id)
                gates = {g["name"]: g["state"] for g in result["gates"]}
                assert result["state"] == "WAIT", gates
                assert all(gates[key] == "PASS" for key in ("a_finance", "pa_finance", "pa_feedback"))
                assert all(gates[key] == "WAIT" for key in (
                    "a_model_proposals", "a_actual_dates", "a_session_projection", "a_runtime_feedback",
                    "pa_model_stages", "pa_actual_roundtrip"))
                assert not result["live_qualified"] and not result["real_alpha_qualified"]
                assert result["new_model_calls"] == 0 and a.provider.calls == calls
                assert budgets == await pool.fetch("select * from workflow.model_grants order by grant_id")
                for table in ("trading.orders", "trading.fills", "workflow.paper_sessions", "pa.model_calls"):
                    assert not await pool.fetchval(f"select count(*) from {table}")
            record_property("controlled_a_run", a_id)
            record_property("controlled_pa_run", pa_id)
            record_property("controlled_gates", str(gates))
        finally:
            await observer.close()
            await execution.close()
            await inputs.close()
