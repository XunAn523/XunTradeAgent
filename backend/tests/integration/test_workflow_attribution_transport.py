import json
from uuid import uuid4

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.trading_hub.adapters.backtest_repository import BacktestRepository
from platforms.trading_hub.domain.backtest_contracts import BacktestRequest
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.application.attribution import BacktestAttributionService
from platforms.workflow_hub.domain.contracts import WorkflowRequest
from tests.contract.test_workflow_attribution import report
from tests.integration.test_kafka_dispatch import dispatch_environment, kafka_delivery


async def test_real_kafka_attribution_is_fixed_scoped_and_repeatable(dispatch_environment):
    repository=WorkflowRepository(dispatch_environment)
    service=BacktestAttributionService(repository)
    source=BacktestRepository(dispatch_environment)
    try:
        workflow=await repository.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519'),'attribution-parent')
        backtest=await source.create(BacktestRequest(mode='USER_STRATEGY',resource_id=uuid4(),revision=1,snapshot_id=uuid4(),scope='EXPLORATORY'),'fixed-technical-source')
        value=report()
        # Explicit isolated stored-report fixture; this test does not claim a new backtest-worker run.
        await (await source.pool()).execute("""update trading.versioned_backtest_runs set state='SUCCEEDED',
            result_json=$2::jsonb,result_hash=$3 where run_id=$1::uuid""",backtest['run_id'],json.dumps(value),canonical_hash(value))
        first=await service.create(workflow['run_id'],backtest['run_id'])
        repeated=await service.create(workflow['run_id'],backtest['run_id'])
        assert first['attribution_id']==repeated['attribution_id']
        worker,record=await kafka_delivery(dispatch_environment,'attribution',first['dispatch_id'],service.execute)
        try:
            await worker.process(record)
            await service.close()
            final=await service.get(workflow['run_id'],first['attribution_id'])
            assert final['state']=='SUCCEEDED' and final['attempts']==1
            assert final['result']['feedback_allowed'] is False
            assert final['result']['llm_feedback'] is None
            assert (await repository.get_run(workflow['run_id']))['stage']=='DATA_CHECK'
            assert await service.get(str(uuid4()),first['attribution_id']) is None
        finally:await worker.repository.close()
    finally:
        await service.close();await source.close();await repository.close()
