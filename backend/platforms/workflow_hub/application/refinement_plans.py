from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.workflow_hub.adapters.repository import WorkflowConflict


async def get_plan(repository,run_id,generation):
    row=await (await repository.pool()).fetchrow('select * from workflow.refinement_plans where run_id=$1::uuid and generation=$2',run_id,generation)
    if row is None:return None
    body=decoded(row['body'])
    if canonical_hash(body)!=row['body_hash']:raise WorkflowConflict('Refinement plan integrity check failed')
    return {**dict(row),'plan_id':str(row['plan_id']),'body':body}


async def role_result(repository,results,run_id,generation):
    plan=await get_plan(repository,run_id,generation) if generation else None
    source=plan['body']['role_source_generation'] if plan and plan['action']=='COMBINATION' else generation
    if source>generation or source<0:raise WorkflowConflict('Refinement role source is invalid')
    return await results.get(run_id,source,'ROLE_EVALUATION',include_series=True)
