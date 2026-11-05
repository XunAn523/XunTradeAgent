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
    bar_limit: int = Field(default=300, ge=40, le=10_000)
    engine_id: str = Field(default="deterministic_baseline_v1", min_length=1, max_length=80)
    # Twenty-four real AlphaMaster updates are the smallest budget that still
    # exposes meaningful progress on a local MVP workstation.
    train_steps: int = Field(default=24, ge=24, le=500)


class FactorPreflightRequest(BaseModel):
    snapshot_id: str = Field(min_length=1, max_length=80)
    warmup: int = Field(default=20, ge=1, le=5000)
    horizon: int = Field(default=1, ge=1, le=1000)
    gap: int = Field(default=0, ge=0, le=1000)


@router.post("/factor-data-preflight")
async def factor_data_preflight(payload: FactorPreflightRequest, services: MvpServices = Depends(get_mvp_services)) -> dict:
    handler = getattr(services.research, "preflight_data", None)
    if handler is None:
        raise HTTPException(status_code=409, detail="Data preflight requires persisted snapshots")
    try:
        return await handler(**payload.model_dump())
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


class StrategyRequest(BaseModel):
    factor_id: str = Field(min_length=1, max_length=80)
    name: str = Field(default="", max_length=120)
    max_target_exposure: float = Field(default=1.0, gt=0, le=1)
    # The normalized signal always carries this key; a null value is valid.
    stop_loss_price: float | None = Field(default=None, gt=0)
    take_profit_price: float | None = Field(default=None, gt=0)
    time_in_force: str = Field(default="DAY", pattern="^(DAY|GTC)$")

    def risk_rules(self) -> dict[str, object]:
        return {
            "max_target_exposure": self.max_target_exposure,
            "stop_loss_price": self.stop_loss_price,
            "take_profit_price": self.take_profit_price,
            "time_in_force": self.time_in_force,
        }


class StrategyStateRequest(BaseModel):
    state: str = Field(pattern="^(ACTIVE|PAUSED|ARCHIVED)$")


class StrategyRevisionRequest(StrategyRequest):
    revision_note: str = Field(default="", max_length=240)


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
            payload.train_steps,
            idempotency_key,
        )}
    except ResearchDataPendingError:
        return {"state": "PENDING", "retry_after_ms": 500, "message": "已加入数据中台采集队列，请等待规范 K 线缓存完成。"}
    except ResearchEngineUnavailableError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/factor-runs")
async def list_factor_runs(services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    return {"runs": await services.research.list_runs()}


@router.get("/factor-runs/active")
async def get_active_factor_run(services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    active = getattr(services.research, "get_active_factor_run", None)
    if active is None:
        return {"run": None}
    return {"run": await active()}


@router.get("/factor-runs/{run_id}")
async def get_factor_run(run_id: str, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    value = await services.research.get_run(run_id)
    if value is None:
        raise HTTPException(status_code=404, detail="Factor run not found")
    return {"run": value}


@router.post("/factor-runs/{run_id}/cancel")
async def cancel_factor_run(run_id: str, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    cancel = getattr(services.research, "cancel_factor_run", None)
    if cancel is None:
        raise HTTPException(status_code=409, detail="当前研究后端不支持停止异步训练任务。")
    value = await cancel(run_id)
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


@router.delete("/factors/{factor_id}")
async def delete_factor(factor_id: str, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    """Revoke a discovered factor without destroying its audit trail."""
    try:
        value = await services.research.delete_factor(factor_id)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if value is None:
        raise HTTPException(status_code=404, detail="Factor not found")
    return {"factor": value}


@router.get("/strategies")
async def list_strategies(services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    return {"strategies": await services.research.list_strategies()}


@router.post("/strategies", status_code=201)
async def create_strategy(
    payload: StrategyRequest,
    services: MvpServices = Depends(get_mvp_services),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", min_length=8, max_length=160),
) -> dict[str, object]:
    try:
        return {"strategy": await services.research.create_strategy(
            payload.factor_id, payload.name, payload.risk_rules(), idempotency_key,
        )}
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/strategies/{strategy_id}")
async def get_strategy(strategy_id: str, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    value = await services.research.get_strategy(strategy_id)
    if value is None:
        raise HTTPException(status_code=404, detail="Strategy not found")
    return {"strategy": value}


@router.patch("/strategies/{strategy_id}/state")
async def update_strategy_state(
    strategy_id: str, payload: StrategyStateRequest, services: MvpServices = Depends(get_mvp_services),
) -> dict[str, object]:
    try:
        return {"strategy": await services.research.set_strategy_state(strategy_id, payload.state)}
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/strategies/{strategy_id}/revisions", status_code=201)
async def create_strategy_revision(
    strategy_id: str, payload: StrategyRevisionRequest, services: MvpServices = Depends(get_mvp_services),
) -> dict[str, object]:
    try:
        return {"strategy": await services.research.create_strategy_revision(
            strategy_id, payload.factor_id, payload.risk_rules(), payload.revision_note,
        )}
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/strategies/{strategy_id}/evaluate")
async def evaluate_strategy(strategy_id: str, services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    try:
        return {"strategy": await services.research.evaluate_strategy(strategy_id)}
    except ResearchDataPendingError:
        return {"state": "PENDING", "retry_after_ms": 500, "message": "closed-bar data collection is pending"}
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/strategy-runs/evaluate-active")
async def evaluate_active_strategies(services: MvpServices = Depends(get_mvp_services)) -> dict[str, object]:
    return {"strategies": await services.research.evaluate_active_strategies()}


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
