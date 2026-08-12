"""Routes for the executable factor/strategy/backtest MVP vertical slice."""
from __future__ import annotations

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, Field

from apps.api.src.dependencies import get_mvp_services
from apps.mvp_service.bootstrap import MvpServices
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.application.mvp_research_service import (
    ResearchDataPendingError,
    ResearchEngineUnavailableError,
)

router = APIRouter(prefix="/v1", tags=["mvp-research"])


class FactorRunRequest(BaseModel):
    provider_id: str = Field(min_length=1, max_length=80)
    instrument_id: str = Field(min_length=1, max_length=160)
    timeframe: CanonicalTimeframe
    bar_limit: int = Field(default=300, ge=40, le=500)
    engine_id: str = Field(default="deterministic_baseline_v1", min_length=1, max_length=80)


class StrategyRequest(BaseModel):
    factor_id: str = Field(min_length=1, max_length=80)
    name: str = Field(default="", max_length=120)


class BacktestRequest(BaseModel):
    mode: str = Field(pattern="^(factor|strategy)$")
    resource_id: str = Field(min_length=1, max_length=80)
    initial_cash: float = Field(ge=0, allow_inf_nan=False)
    initial_position: float = Field(allow_inf_nan=False)


@router.get("/factor-capabilities")
async def factor_capabilities() -> dict[str, object]:
    from platforms.factor_hub.application.mvp_research_service import MvpResearchService
    return MvpResearchService.capabilities()


@router.get("/factor-engines")
async def factor_engines() -> dict[str, object]:
    from platforms.factor_hub.application.mvp_research_service import MvpResearchService
    return {"engines": MvpResearchService.engine_catalog()}


@router.post("/factor-runs", status_code=201)
async def create_factor_run(
    payload: FactorRunRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", min_length=8, max_length=160),
    services: MvpServices = Depends(get_mvp_services),
) -> dict[str, object]:
    try:
        return {"run": await services.research.create_factor_run(
            payload.provider_id,
            payload.instrument_id,
            payload.timeframe,
            payload.bar_limit,
            payload.engine_id,
            idempotency_key,
        )}
    except ResearchDataPendingError:
        return {"state": "PENDING", "retry_after_ms": 500, "message": "已加入数据中台采集队列，请等待规范 K 线缓存完成。"}
    except ResearchEngineUnavailableError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/factor-runs")
async def list_factor_runs(services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    return {"runs": await services.research.list_runs()}


@router.get("/factor-runs/{run_id}")
async def get_factor_run(run_id: str, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    value = await services.research.get_run(run_id)
    if value is None:
        raise HTTPException(status_code=404, detail="Factor run not found")
    return {"run": value}


@router.get("/factors")
async def list_factors(services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    return {"factors": await services.research.list_factors()}


@router.post("/factors/{factor_id}/publish")
async def publish_factor(factor_id: str, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    value = await services.research.publish_factor(factor_id)
    if value is None:
        raise HTTPException(status_code=404, detail="Factor not found")
    return {"factor": value}


@router.get("/strategies")
async def list_strategies(services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    return {"strategies": await services.research.list_strategies()}


@router.post("/strategies", status_code=201)
async def create_strategy(payload: StrategyRequest, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    try:
        return {"strategy": await services.research.create_strategy(payload.factor_id, payload.name)}
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/backtest-runs", status_code=201)
async def create_backtest(payload: BacktestRequest, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    try:
        return {
            "run": await services.research.create_backtest(
                payload.mode,
                payload.resource_id,
                payload.initial_cash,
                payload.initial_position,
            )
        }
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/backtest-runs/{run_id}")
async def get_backtest(run_id: str, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    value = await services.research.get_backtest(run_id)
    if value is None:
        raise HTTPException(status_code=404, detail="Backtest not found")
    return {"run": value}


@router.get("/workspace/overview")
async def workspace_overview(services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    return {"overview": await services.research.overview()}
