import asyncio
import json

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.trading_hub.adapters.backtest_repository import BacktestRepository
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.domain.attribution import describe
from platforms.workflow_hub.domain.contracts import WorkflowRequest


class BacktestAttributionService:
    def __init__(self, repository):
        self.repository=repository
        self.backtests=BacktestRepository(repository.database_url)

    async def close(self):
        await self.backtests.close()

    async def create(self, run_id, backtest_id):
        source=await self.backtests.get(backtest_id)
        if source is None or source['state']!='SUCCEEDED':
            raise WorkflowConflict('Attribution requires a completed accessible backtest')
        # Existing repository verifies full CH projection counts and report hash before return.
        await asyncio.to_thread(describe,source['report'],source['result_hash'])
        async with (await self.repository.pool()).acquire() as connection:
            async with connection.transaction():
                run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid and tenant_id=$2::uuid for update',run_id,LOCAL_TENANT_ID)
                if run is None or run['state']=='CANCELLED':
                    raise WorkflowConflict('Workflow is absent or cancelled')
                row=await connection.fetchrow('select * from workflow.attributions where run_id=$1::uuid and backtest_run_id=$2::uuid and source_hash=$3',run_id,backtest_id,source['result_hash'])
                if row is None:
                    pending=await connection.fetchval("select count(*) from workflow.attributions where run_id=$1::uuid and state='QUEUED'",run_id)
                    budget=WorkflowRequest.model_validate(decoded(run['request'])).budget
                    if run['stage_attempts']+pending>=budget.max_stage_attempts:
                        raise WorkflowConflict('Attribution stage budget is exhausted or reserved')
                    identifier=new_uuid7()
                    await connection.execute("""insert into workflow.attributions(attribution_id,run_id,backtest_run_id,source_hash,state)
                        values($1::uuid,$2::uuid,$3::uuid,$4,'QUEUED')""",identifier,run_id,backtest_id,source['result_hash'])
                    dispatch=await self.repository.enqueue_in(connection,'attribution',run_id,identifier,{'attribution_id':identifier})
                    await connection.execute('update workflow.attributions set dispatch_id=$2::uuid where attribution_id=$1::uuid',identifier,dispatch)
                else:identifier=str(row['attribution_id'])
        return await self.get(run_id,identifier)

    async def get(self, run_id, identifier):
        row=await (await self.repository.pool()).fetchrow('''select a.* from workflow.attributions a join workflow.runs r using(run_id)
            where r.tenant_id=$1::uuid and a.run_id=$2::uuid and a.attribution_id=$3::uuid''',LOCAL_TENANT_ID,run_id,identifier)
        if row is None:return None
        result=decoded(row['result'])
        if result is not None and canonical_hash(result)!=row['result_hash']:
            raise WorkflowConflict('Attribution integrity check failed')
        return {**{k:str(v) if k.endswith('_id') else v for k,v in dict(row).items()},'result':result}

    async def execute(self, grant):
        repo=self.repository;identifier=grant['payload']['attribution_id']
        async with (await repo.pool()).acquire() as connection:
            async with connection.transaction():
                await repo.fence(connection,str(grant['dispatch_id']),str(grant['lease_token']))
                row=await connection.fetchrow('''select a.*,r.state as workflow_state,r.stage_attempts,r.request
                    from workflow.attributions a join workflow.runs r using(run_id)
                    where a.attribution_id=$1::uuid and r.tenant_id=$2::uuid for update of a,r''',identifier,LOCAL_TENANT_ID)
                if row is None or str(row['dispatch_id'])!=str(grant['dispatch_id']):
                    raise WorkflowConflict('Unknown attribution task scope')
                if row['state']!='QUEUED':return True
                if row['workflow_state']=='PAUSED':return False
                if row['workflow_state']=='CANCELLED':
                    await connection.execute("update workflow.attributions set state='CANCELLED' where attribution_id=$1::uuid",identifier)
                    return True
                budget=WorkflowRequest.model_validate(decoded(row['request'])).budget
                if row['stage_attempts']>=budget.max_stage_attempts:
                    await connection.execute("update workflow.attributions set state='BUDGET_EXHAUSTED' where attribution_id=$1::uuid",identifier)
                    return True
                await connection.execute('update workflow.runs set stage_attempts=stage_attempts+1 where run_id=$1',row['run_id'])
                await connection.execute('update workflow.attributions set attempts=attempts+1 where attribution_id=$1::uuid',identifier)
        source=await self.backtests.get(str(row['backtest_run_id']))
        if source is None or source['state']!='SUCCEEDED' or source['result_hash']!=row['source_hash']:
            raise WorkflowConflict('Fixed attribution source has changed')
        result=await asyncio.to_thread(describe,source['report'],row['source_hash'])
        async with (await repo.pool()).acquire() as connection:
            async with connection.transaction():
                await repo.fence(connection,str(grant['dispatch_id']),str(grant['lease_token']))
                workflow=await connection.fetchrow('select state from workflow.runs where run_id=$1 for update',row['run_id'])
                if workflow['state']=='CANCELLED':
                    await connection.execute("update workflow.attributions set state='CANCELLED' where attribution_id=$1::uuid",identifier)
                else:
                    await connection.execute("""update workflow.attributions set state='SUCCEEDED',result=$2::jsonb,result_hash=$3,
                        completed_at=clock_timestamp() where attribution_id=$1::uuid and result is null""",identifier,json.dumps(result),canonical_hash(result))
        return True
