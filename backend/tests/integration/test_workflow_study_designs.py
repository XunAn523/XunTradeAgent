import pytest

from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import WorkflowRequest, Stage
from tests.integration.test_quant_workflow_repository import grant


async def test_unclassified_replay_does_not_get_model_or_independent_authority(f1_fixture):
    repo=WorkflowRepository(f1_fixture.snapshots._database_url)
    study=StudyDesignService(repo,f1_fixture.snapshots)
    try:
        run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',snapshot_id=f1_fixture.snapshot['snapshot_id']),'scoped-study')
        delivery=DataDeliveryService(repo,f1_fixture.snapshots)
        worker=WorkflowWorker(repo,{Stage.DATA_CHECK:delivery.execute,Stage.RESEARCH_DESIGN:study.execute})
        await worker.execute(await grant(repo,run['run_id']))
        await worker.execute(await grant(repo,run['run_id']))
        saved=await study.get(run['run_id'])
        assert saved['scope']=='UNSEEN_HOLDOUT_REQUIRED'
        current=await repo.get_run(run['run_id'])
        assert current['state']=='WAITING' and current['stage']=='RESEARCH_DESIGN'
        with pytest.raises(ValueError,match='grant'):
            await study.model_input(run['run_id'])
        with pytest.raises(Exception,match='immutable'):
            await (await repo.pool()).execute("update workflow.study_designs set scope='SYNTHETIC_TECHNICAL' where run_id=$1::uuid",run['run_id'])
    finally:await repo.close()
