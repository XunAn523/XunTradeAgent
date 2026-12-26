"""Workflow commands never accept results, data grants or execution approvals."""
from uuid import UUID
from pydantic import BaseModel, ConfigDict

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response

from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.domain.contracts import Stage, WorkflowRequest
from platforms.workflow_hub.application.attribution import BacktestAttributionService
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.application.study import StudyDesignService

router = APIRouter(prefix='/v1/quant-workflows',tags=['quant-workflows'])


class AttributionRequest(BaseModel):
    model_config=ConfigDict(extra='forbid')
    backtest_run_id: UUID


def repository(request: Request):
    value = request.app.state.workflow_repository
    if value is None:
        raise HTTPException(status_code=409,detail='Quant workflows are disabled; enable the unified deployment explicitly')
    return value


async def attributions(repo=Depends(repository)):
    service=BacktestAttributionService(repo)
    try:yield service
    finally:await service.close()


@router.get('/capabilities')
async def capabilities(request: Request):
    return {'contract_version':'quant-workflow-v1','enabled':request.app.state.workflow_repository is not None,
            'stages':list(Stage),'implemented_stage_handlers':[str(stage) for stage in Stage], 'end_to_end_qualified':False,
            'backtest_attribution':'DESCRIPTIVE_ONLY_REQUIRES_SCOPE_REVIEW',
            'quant_bundle_feedback':'BOUNDED_SCOPED_ROLE_ABLATION_AND_REFINEMENT',
            'runtime_feedback':'ACTUAL_RECONCILED_WINDOW_SCOPED_SUCCESSOR_AND_NEW_HOLDOUT',
            'future_holdout':'DECLARED_BEFORE_FIRST_OPEN_VERIFIED_RANGE_NEW_SNAPSHOT',
            'paper_version_handoff':'EXPLICIT_FLAT_ACCOUNTS_DIRECT_SUCCESSOR_OR_ROLLBACK',
            'source':'QUANT_STRATEGY','modes':['research','synthetic_paper'],'live_supported':False}


@router.post('',status_code=202)
async def create(payload: WorkflowRequest,key: str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    try:
        return {'run':await repo.create(payload,key)}
    except WorkflowConflict as error:
        raise HTTPException(status_code=409,detail=str(error)) from error


@router.get('')
async def list_runs(limit: int=Query(default=20,ge=1,le=100),repo=Depends(repository)):
    return {'items':await repo.list_runs(limit)}


@router.get('/overview')
async def workflow_overview(request: Request):
    from apps.api.src.workflow_overview import overview

    state = request.app.state
    store = getattr(state, 'chat_history', None) or getattr(state, 'workflow_repository', None)
    if store is None:
        store = getattr(state, 'pa_inputs', None)
    return await overview(await store.pool() if store is not None else None,
                          quant=getattr(state, 'workflow_repository', None) is not None,
                          pa=getattr(state, 'pa_inputs', None) is not None)


@router.get('/acceptance')
def acceptance_center(request: Request, response: Response):
    from apps.api.src.acceptance_center import require_local, snapshot

    require_local(request)
    response.headers['Cache-Control'] = 'no-store'
    return snapshot()


@router.get('/{run_id}')
async def get(run_id: UUID,repo=Depends(repository)):
    value = await repo.get_run(str(run_id))
    if value is None:
        raise HTTPException(status_code=404,detail='Workflow was not found')
    try:
        from platforms.workflow_hub.application.combinations import CombinationService
        from platforms.workflow_hub.application.refinement_plans import get_plan
        from platforms.workflow_hub.application.independent_validation import IndependentValidationService
        from platforms.workflow_hub.application.paper_admission import BundlePaperAdmission
        return {'run':value,'steps':await repo.steps(str(run_id)),
                'data_requirement':await DataDeliveryService(repo,None).get(str(run_id)),
                'study_design':await StudyDesignService(repo,None).get(str(run_id)),
                'combination_set':await CombinationService(repo,None).get(str(run_id),value['generation']),
                'refinement_plan':await get_plan(repo,str(run_id),value['generation']),
                'bundle_qualification':await IndependentValidationService(repo,None).get(str(run_id)),
                'paper_binding':await BundlePaperAdmission(repo,None).get(str(run_id))}
    except WorkflowConflict as error:
        raise HTTPException(status_code=409,detail=str(error)) from error


@router.post('/{run_id}/attributions',status_code=202)
async def create_attribution(run_id: UUID,payload: AttributionRequest,service=Depends(attributions)):
    try:return {'attribution':await service.create(str(run_id),str(payload.backtest_run_id))}
    except (WorkflowConflict,ValueError) as error:
        raise HTTPException(status_code=409,detail=str(error)) from error


@router.get('/{run_id}/attributions/{identifier}')
async def get_attribution(run_id: UUID,identifier: UUID,service=Depends(attributions)):
    try:value=await service.get(str(run_id),str(identifier))
    except WorkflowConflict as error:raise HTTPException(status_code=409,detail=str(error)) from error
    if value is None:raise HTTPException(status_code=404,detail='Attribution was not found')
    return {'attribution':value}


@router.get('/{run_id}/evidence')
async def evidence(run_id: UUID,repo=Depends(repository)):
    from platforms.workflow_hub.application.evidence import WorkflowEvidence
    if await repo.get_run(str(run_id)) is None:raise HTTPException(status_code=404,detail='Workflow was not found')
    try:return {'evidence':await WorkflowEvidence(repo).get(str(run_id))}
    except WorkflowConflict as error:raise HTTPException(status_code=409,detail=str(error)) from error


@router.post('/{run_id}/paper/{action}')
async def paper_control(run_id: UUID,action: str,key: str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    from platforms.workflow_hub.application.paper_controls import BundlePaperControls
    from platforms.data_hub.domain.data_use import DataUseDeniedError
    try:value=await BundlePaperControls(repo).execute(str(run_id),action,key)
    except (ValueError,DataUseDeniedError) as error:raise HTTPException(status_code=409,detail=str(error)) from error
    if value is None:raise HTTPException(status_code=404,detail='Workflow Paper binding was not found')
    return {'command':value}


@router.post('/{run_id}/paper-version/{action}')
async def paper_version(run_id: UUID,action: str,key: str=Header(alias='Idempotency-Key',min_length=8,max_length=160),repo=Depends(repository)):
    from platforms.workflow_hub.application.paper_versions import PaperVersions
    from platforms.data_hub.domain.data_use import DataUseDeniedError
    try:value=await PaperVersions(repo).execute(str(run_id),action,key)
    except (ValueError,DataUseDeniedError) as error:raise HTTPException(status_code=409,detail=str(error)) from error
    if value is None:raise HTTPException(status_code=404,detail='Workflow Paper binding was not found')
    return {'command':value}


@router.post('/{run_id}/{action}')
async def control(run_id: UUID,action: str,repo=Depends(repository)):
    try:
        value = await repo.control(str(run_id),action)
    except WorkflowConflict as error:
        raise HTTPException(status_code=409,detail=str(error)) from error
    if value is None:
        raise HTTPException(status_code=404,detail='Workflow was not found')
    return {'run':value}
