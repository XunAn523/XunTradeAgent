from uuid import UUID
from typing import Literal

from fastapi import APIRouter,Depends,Header,Query
from pydantic import BaseModel,ConfigDict,Field

from apps.api.src.dependencies import get_strategy_authoring_services
from platforms.trading_hub.application.paper_strategy_bindings import PaperRoutingDisabled,PaperBindingConflict

router=APIRouter(prefix='/v1/paper-strategies',tags=['paper-strategies'])


class EnablePaperStrategy(BaseModel):
    model_config=ConfigDict(extra='forbid')
    strategy_id:UUID
    revision:int=Field(ge=1,le=1000000,strict=True)
    seed_snapshot_id:UUID


class PaperStrategyState(BaseModel):
    model_config=ConfigDict(extra='forbid')
    state:Literal['ACTIVE','PAUSED']


def binding_service(services=Depends(get_strategy_authoring_services)):
    if services.paper_bindings is None:
        raise PaperRoutingDisabled('Paper bindings require persistent strategy and snapshot services')
    return services.paper_bindings


@router.get('/capabilities')
async def capabilities(services=Depends(get_strategy_authoring_services)):
    service=services.paper_bindings
    return {'enabled':bool(service and service.enabled),'persistent':service is not None,'channel':'PAPER',
        'market':'CN_MAIN_BOARD_DAILY','account_alias':'Paper 默认账户','history_limit':10000}


@router.get('/signals/{signal_id}')
async def signal_detail(signal_id:UUID,service=Depends(binding_service)):
    return {'signal':await service.signals.get(str(signal_id))}


@router.get('/{binding_id}/signals')
async def signal_list(binding_id:UUID,offset:int=Query(0,ge=0,le=1000000),limit:int=Query(20,ge=1,le=100),service=Depends(binding_service)):
    return await service.signals.list(str(binding_id),offset=offset,limit=limit)


@router.get('')
async def list_bindings(offset:int=Query(0,ge=0,le=1000000),limit:int=Query(20,ge=1,le=100),service=Depends(binding_service)):
    return await service.list(offset=offset,limit=limit)


@router.get('/{binding_id}')
async def binding_detail(binding_id:UUID,service=Depends(binding_service)):
    return {'binding':await service.get(str(binding_id))}


@router.post('',status_code=201)
async def enable_binding(payload:EnablePaperStrategy,idempotency_key:str=Header(alias='Idempotency-Key',min_length=8,max_length=120),service=Depends(binding_service)):
    try:
        return await service.enable(str(payload.strategy_id),payload.revision,str(payload.seed_snapshot_id),key=idempotency_key)
    except ValueError as error:
        raise PaperBindingConflict('Paper binding preflight failed; verify the snapshot, funding and registered scope') from error


@router.post('/{binding_id}/state')
async def binding_state(binding_id:UUID,payload:PaperStrategyState,idempotency_key:str=Header(alias='Idempotency-Key',min_length=8,max_length=120),service=Depends(binding_service)):
    try:
        return await service.set_state(str(binding_id),payload.state,key=idempotency_key)
    except ValueError as error:
        raise PaperBindingConflict('Paper binding preflight failed; verify the snapshot, funding and registered scope') from error
