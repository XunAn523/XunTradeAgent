"""Read-only observation must not promote controlled or future evidence to PASS."""
from platforms.workflow_hub.application.loop_acceptance import LoopAcceptance,state
from tests.workflow_support import technical_pipeline,pump_until
from tests.integration.test_kafka_dispatch import dispatch_environment

async def test_loop_readonly_observer_keeps_current_technical_run_waiting(dispatch_environment,tmp_path,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'));monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    async with technical_pipeline(dispatch_environment,tmp_path) as f:
        await pump_until(f,'PAPER_RUNNING');pool=await f.repo.pool();inspection=LoopAcceptance(dispatch_environment)
        before=await pool.fetchrow('select * from workflow.model_grants')
        try:
            gates=await inspection.workflow_a(f.run['run_id'])
            assert state(gates)=='WAIT'
            assert next(g for g in gates if g['name']=='a_finance')['state']=='PASS'
            dates=next(g for g in gates if g['name']=='a_actual_dates')
            assert dates['state']=='WAIT' and dates['evidence']['verified_window_sessions']==0
            assert next(g for g in gates if g['name']=='a_runtime_feedback')['state']=='WAIT'
            assert before==await pool.fetchrow('select * from workflow.model_grants')
            assert await pool.fetchval('select count(*) from workflow.paper_sessions')==0
            assert await pool.fetchval('select count(*) from workflow.runtime_feedback_plans')==0
            assert await pool.fetchval('select count(*) from trading.orders')==0
            await pool.execute('update trading.account_balances set available_cash=available_cash+1 where account_id=(select account_id from workflow.paper_bindings)')
            result=await inspection.inspect(f.run['run_id'],'00000000-0000-0000-0000-000000000001')
            assert result['state']=='FAIL'
            assert next(g for g in result['gates'] if g['name']=='a_inspection')['state']=='FAIL'
            assert next(g for g in result['gates'] if g['name']=='pa_inspection')['state']=='FAIL'
        finally:await inspection.close()
