from uuid import UUID

from fastapi import APIRouter,Depends,Header,Query
from pydantic import BaseModel,ConfigDict,Field

from apps.api.src.dependencies import get_runtime_operations
from platforms.shared.kernel.errors import DataHubError

router=APIRouter(prefix='/v1/runtime',tags=['runtime-operations'])


class RuntimeRecordNotFound(DataHubError):
    code='RUNTIME_RECORD_NOT_FOUND'
    status_code=404


class ReplayRequest(BaseModel):
    model_config=ConfigDict(extra='forbid')
    reason:str=Field(min_length=1,max_length=500)


@router.get('/status')
async def runtime_status(operations=Depends(get_runtime_operations)):
    return await operations.status()


@router.get('/collection-health')
async def collection_health(operations=Depends(get_runtime_operations)):
    return await operations.collection_health()


@router.get('/consumer-deliveries')
async def consumer_deliveries(limit:int=Query(20,ge=1,le=100),offset:int=Query(0,ge=0,le=1000000),operations=Depends(get_runtime_operations)):
    return {'deliveries':await operations.recovery().list_deliveries(limit=limit,offset=offset)}


@router.post('/consumer-deliveries/{delivery_id}/replays',status_code=202)
async def replay_delivery(delivery_id:UUID,body:ReplayRequest,
        idempotency_key:str=Header(alias='Idempotency-Key',min_length=8,max_length=120),operations=Depends(get_runtime_operations)):
    request=await operations.recovery().submit(str(delivery_id),reason=body.reason,request_key=idempotency_key)
    return {'replay':request}


@router.get('/consumer-replays/{replay_id}')
async def replay_status(replay_id:UUID,operations=Depends(get_runtime_operations)):
    result=await operations.recovery().get_request(str(replay_id))
    if result is None:
        raise RuntimeRecordNotFound('Recovery request was not found in this consumer scope')
    return {'replay':result}


def collection_tasks(operations):
    from platforms.shared.adapters.postgres.collection_tasks import CollectionTasks
    from apps.operations_service.bootstrap import RuntimeNotEnabled
    if not operations.stack.unified:raise RuntimeNotEnabled('Unified collection operations are not enabled')
    return CollectionTasks(operations.research.database_url)


@router.get('/collection-tasks')
async def list_collection_tasks(state:str|None=None,limit:int=Query(20,ge=1,le=100),offset:int=Query(0,ge=0,le=1000000),operations=Depends(get_runtime_operations)):
    repository=collection_tasks(operations)
    try:return await repository.list(state=state,limit=limit,offset=offset)
    finally:await repository.close()


@router.get('/collection-tasks/{dispatch_id}/attempts')
async def collection_attempts(dispatch_id:UUID,limit:int=Query(20,ge=1,le=100),offset:int=Query(0,ge=0,le=1000000),operations=Depends(get_runtime_operations)):
    repository=collection_tasks(operations)
    try:return await repository.attempts(str(dispatch_id),limit=limit,offset=offset)
    finally:await repository.close()


@router.post('/collection-tasks/{dispatch_id}/redrives',status_code=202)
async def redrive_collection(dispatch_id:UUID,body:ReplayRequest,
    idempotency_key:str=Header(alias='Idempotency-Key',min_length=8,max_length=120),operations=Depends(get_runtime_operations)):
    repository=collection_tasks(operations)
    try:return {'redrive':await repository.redrive(str(dispatch_id),key=idempotency_key,reason=body.reason)}
    finally:await repository.close()
