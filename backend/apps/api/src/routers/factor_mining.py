"""Verified F1 template research, explicit publication and historical reads."""
from fastapi import APIRouter,Depends,HTTPException,Header,Query
from uuid import UUID
import re
from pydantic import AwareDatetime,Field

from apps.api.src.dependencies import get_factor_mining_services
from apps.factor_mining_service.bootstrap import FactorMiningServices
from platforms.data_hub.application.data_policy import authorize_source

from platforms.data_hub.domain.data_use import DataUse, require_data_use
from platforms.factor_hub.domain.mining_contracts import MiningRequest, PublishRevision, CONTRACT_VERSION,Contract,RUNTIME_POLICY
from platforms.factor_hub.domain.registry import registry_manifest
from platforms.factor_hub.domain.template_search import template_count


router = APIRouter(prefix="/v1/factor-mining", tags=["factor-mining"])


@router.get("/capabilities")
async def capabilities(services:FactorMiningServices=Depends(get_factor_mining_services)) -> dict:
    from platforms.factor_hub.adapters.qualified_alpha_runtime import status as alpha_status
    return {"contract_version": CONTRACT_VERSION, "formal_mining_enabled":services.enabled and services.repository is not None,
            'formal_protocol_supported':True,'runtime_policy':RUNTIME_POLICY,
            "durable_queue_enabled":services.enabled and services.repository is not None,
            "modes": ["TIMESERIES_SINGLE"], "engines": [{"engine_id": "template_search_v1",
            "runtime_status": "READY", "protocol_status": "PASSED"},
            {"engine_id": "deterministic_baseline_v1", "runtime_status": "READY", "protocol_status": "LEGACY_COMPATIBILITY"},
            {"engine_id": "alpha_master_rl_v1", "protocol_status": "NOT_ENABLED"},
            {"engine_id":"alpha_master_rl_qualified_v1","protocol_status":"QUALIFIED_SUBSET_V1","runtime_status":alpha_status(),
             "features":["RET","HL_RANGE"],"operators":["ADD","SUB","MUL","NEG"]},
            {"engine_id":"factor_combination_v1","protocol_status":"FIXED_REVISIONS_TRAIN_VALIDATION_HOLDOUT_V1","runtime_status":"READY"}],
            "registry": registry_manifest(), "publication_schema": PublishRevision.model_json_schema()}


@router.post("/validate-request")
async def validate_request(request: MiningRequest) -> dict:
    if request.source:
        require_data_use(request.source.provider_id, DataUse.FACTOR)
    return {"contract_version": CONTRACT_VERSION, "request": request.canonical(),
            "request_hash": request.request_hash(), "configured_attempts": template_count(request),
            "registry": registry_manifest(request.engine_id), "formal_mining_enabled": False,
            'validation_only':True,'formal_protocol_supported':True,
            "message": "配置结构已校验；请运行数据预检，以已冻结请求创建独立研究任务。"}


def queue(services:FactorMiningServices):
    if services.repository is None:
        raise HTTPException(status_code=409,detail="Factor mining requires PostgreSQL persistence")
    return services.repository


@router.post("/preflight")
async def preflight_request(request:MiningRequest,services:FactorMiningServices=Depends(get_factor_mining_services)):
    if services.preflight is None or not services.enabled:
        raise HTTPException(status_code=409,detail="Factor preflight requires the enabled PostgreSQL research service")
    try:
        await authorize_request(request,services)
    except ValueError as exc:
        raise HTTPException(status_code=422,detail=str(exc)) from exc
    return await services.preflight.inspect(request)


async def authorize_request(request,services):
    if request.source:
        await authorize_source(services.database_url,request.source.provider_id,request.source.instrument_id.split(":",1)[0],DataUse.FACTOR)
        instrument=request.source.instrument_id
    else:
        snapshot=await services.snapshots.authorize(str(request.snapshot_id),DataUse.FACTOR)
        if len(snapshot["members"])!=1 or snapshot["members"][0]["timeframe"]!="1d":
            raise ValueError("F1 requires a single instrument daily snapshot")
        instrument=snapshot["members"][0]["instrument_id"]
    if request.validation.evaluation_scope=="FORMAL_RESEARCH" and not re.fullmatch(r"EQUITY:CN\.SSE:(600|601|603|605)\d{3}",instrument):
        raise ValueError("formal F1 currently supports normal SSE main-board daily inputs")


@router.post("/runs",status_code=201)
async def create_run(request:MiningRequest,key:str=Header(alias="Idempotency-Key",min_length=8,max_length=160),
                     services:FactorMiningServices=Depends(get_factor_mining_services)) -> dict:
    repository=queue(services)
    if not services.enabled:
        raise HTTPException(status_code=409,detail="Factor mining queue is disabled")
    previous=await repository.existing(key,request.request_hash())
    if previous:
        return {"run":previous}
    try:
        await authorize_request(request,services)
    except ValueError as exc:
        raise HTTPException(status_code=422,detail=str(exc)) from exc
    return {"run":await repository.create(request,key)}


@router.get("/runs")
async def list_runs(offset:int=Query(default=0,ge=0,le=100000),limit:int=Query(default=20,ge=1,le=100),
                    services:FactorMiningServices=Depends(get_factor_mining_services)) -> dict:
    return await queue(services).list(offset=offset,limit=limit)


@router.get("/runs/{run_id}")
async def get_run(run_id:UUID,services:FactorMiningServices=Depends(get_factor_mining_services)) -> dict:
    run=await queue(services).get(str(run_id))
    if run is None:
        raise HTTPException(status_code=404,detail="factor mining run was not found")
    return {"run":run}


@router.post("/runs/{run_id}/cancel")
async def cancel_run(run_id:UUID,services:FactorMiningServices=Depends(get_factor_mining_services)) -> dict:
    run=await queue(services).cancel(str(run_id))
    if run is None:
        raise HTTPException(status_code=404,detail="factor mining run was not found")
    return {"run":run}


@router.get("/runs/{run_id}/events")
async def events(run_id:UUID,after:int=Query(default=0,ge=0),limit:int=Query(default=100,ge=1,le=200),
                 services:FactorMiningServices=Depends(get_factor_mining_services)) -> dict:
    return {"events":await queue(services).events(str(run_id),after=after,limit=limit)}


def library(services):
    queue(services)
    if services.library is None:
        raise HTTPException(status_code=503,detail="factor library is unavailable")
    return services.library


@router.get("/factors")
async def list_factors(offset:int=Query(default=0,ge=0,le=100000),limit:int=Query(default=20,ge=1,le=100),
                       services:FactorMiningServices=Depends(get_factor_mining_services)):
    return await library(services).list(offset=offset,limit=limit)


@router.get("/legacy-history")
async def legacy_history(offset:int=Query(default=0,ge=0,le=100000),limit:int=Query(default=20,ge=1,le=100),
                         services:FactorMiningServices=Depends(get_factor_mining_services)):
    return await library(services).legacy_history(offset,limit)


@router.get("/factors/{factor_id}/revisions/{revision}")
async def get_revision(factor_id:UUID,revision:int,services:FactorMiningServices=Depends(get_factor_mining_services)):
    if revision<1:
        raise HTTPException(status_code=422,detail="revision must be positive")
    value=await library(services).inspect(str(factor_id),revision)
    if not services.enabled:
        value.update(can_publish=False,publication_reasons=[*value["publication_reasons"],"FACTOR_MINING_DISABLED"])
    return {"factor":value}


@router.post("/publications")
async def publish_revision(request:PublishRevision,key:str=Header(alias="Idempotency-Key",min_length=8,max_length=160),
                           services:FactorMiningServices=Depends(get_factor_mining_services)):
    if not services.enabled:
        raise HTTPException(status_code=409,detail="new factor publications are disabled")
    return {"publication":await library(services).publish(request,key)}


@router.get('/factors/{factor_id}/revisions/{revision}/references')
async def revision_references(factor_id:UUID,revision:int,offset:int=Query(default=0,ge=0,le=100000),
    limit:int=Query(default=20,ge=1,le=100),services:FactorMiningServices=Depends(get_factor_mining_services)):
    if revision<1:
        raise HTTPException(status_code=422,detail='revision must be positive')
    return await library(services).references(str(factor_id),revision,offset=offset,limit=limit)


class EvaluateFactor(Contract):
    snapshot_id:UUID
    as_of:AwareDatetime | None=None


class RevokeFactor(Contract):
    reason:str=Field(min_length=1,max_length=500)


@router.post("/factors/{factor_id}/revisions/{revision}/revoke")
async def revoke_factor(factor_id:UUID,revision:int,request:RevokeFactor,
    key:str=Header(alias="Idempotency-Key",min_length=8,max_length=160),services:FactorMiningServices=Depends(get_factor_mining_services)):
    if revision<1:
        raise HTTPException(status_code=422,detail="revision must be positive")
    return {"factor":await library(services).revoke(str(factor_id),revision,reason=request.reason,key=key)}


@router.get("/runs/{run_id}/trials")
async def trials(run_id:UUID,offset:int=Query(default=0,ge=0,le=100000),limit:int=Query(default=20,ge=1,le=100),
                  services:FactorMiningServices=Depends(get_factor_mining_services)):
    return await queue(services).trials(str(run_id),offset=offset,limit=limit)


@router.get("/runs/{run_id}/trials/{sequence}")
async def trial_detail(run_id:UUID,sequence:int,include_series:bool=False,services:FactorMiningServices=Depends(get_factor_mining_services)):
    return {"trial":await library(services).trial_detail(str(run_id),sequence,include_series=include_series)}


@router.post("/factors/{factor_id}/revisions/{revision}/evaluate")
async def evaluate_factor(factor_id:UUID,revision:int,request:EvaluateFactor,
                          services:FactorMiningServices=Depends(get_factor_mining_services)):
    if not services.enabled:
        raise HTTPException(status_code=409,detail="new factor evaluations are disabled")
    if revision<1:
        raise HTTPException(status_code=422,detail="revision must be positive")
    try:
        return {"evaluation":await library(services).evaluate(str(factor_id),revision,snapshot_id=str(request.snapshot_id),as_of=request.as_of)}
    except ValueError as exc:
        raise HTTPException(status_code=422,detail=str(exc)) from exc
