"""A retry of one sealed evaluation cannot consume another trial slot."""
import pytest

from platforms.workflow_hub.application.bundle_research import admit_backtests
from platforms.workflow_hub.domain.contracts import Stage
from platforms.workflow_hub.application.study import StudyDesignService
from tests.integration.test_quant_workflow_repository import grant
from tests.workflow_support import synthetic_study


async def test_same_independent_admission_remains_one_slot_after_retry(fresh_database_url,tmp_path):
    f=await synthetic_study(fresh_database_url,tmp_path/'input');pool=await f.repo.pool()
    try:
        async with pool.acquire() as c,c.transaction():
            await f.repo._new_step(c,f.run['run_id'],0,Stage.INDEPENDENT_VALIDATION,dispatch=True)
            await c.execute("update workflow.runs set state='QUEUED' where run_id=$1::uuid",f.run['run_id'])
        current=await grant(f.repo,f.run['run_id']);context=await f.repo.begin(current)
        context['_lease']={'dispatch_id':str(current['dispatch_id']),'token':str(current['lease_token'])}
        design=await StudyDesignService(f.repo,f.snapshots).get(f.run['run_id'])
        assert await admit_backtests(f.repo,context,'INDEPENDENT',1,'a'*64,design['plan'])
        assert await admit_backtests(f.repo,context,'INDEPENDENT',1,'a'*64,design['plan'])
        assert await pool.fetchval('select sum(trial_count) from workflow.backtest_admissions')==1
        with pytest.raises(ValueError,match='count changed'):
            await admit_backtests(f.repo,context,'INDEPENDENT',2,'a'*64,design['plan'])
        assert await pool.fetchval('select count(*) from workflow.research_results')==0
    finally:await f.repo.close();await f.snapshots.close()
