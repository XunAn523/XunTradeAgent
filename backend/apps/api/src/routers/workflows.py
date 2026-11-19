"""Workflow commands never accept results, data grants or execution approvals."""
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request

from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.domain.contracts import Stage, WorkflowRequest

router = APIRouter(prefix='/v1/quant-workflows',tags=['quant-workflows'])


def repository(request: Request):
    value = request.app.state.workflow_repository
    if value is None:
        raise HTTPException(status_code=409,detail='Quant workflows are disabled; enable the unified deployment explicitly')
    return value


@router.get('/capabilities')
async def capabilities(request: Request):
    return {'contract_version':'quant-workflow-v1','enabled':request.app.state.workflow_repository is not None,
            'stages':list(Stage),'implemented_stage_handlers':[], 'end_to_end_qualified':False,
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


@router.get('/{run_id}')
async def get(run_id: UUID,repo=Depends(repository)):
    value = await repo.get_run(str(run_id))
    if value is None:
        raise HTTPException(status_code=404,detail='Workflow was not found')
    try:
        return {'run':value,'steps':await repo.steps(str(run_id))}
    except WorkflowConflict as error:
        raise HTTPException(status_code=409,detail=str(error)) from error


@router.post('/{run_id}/{action}')
async def control(run_id: UUID,action: str,repo=Depends(repository)):
    try:
        value = await repo.control(str(run_id),action)
    except WorkflowConflict as error:
        raise HTTPException(status_code=409,detail=str(error)) from error
    if value is None:
        raise HTTPException(status_code=404,detail='Workflow was not found')
    return {'run':value}
