"""APIs for user-authored Python strategies and their auditable route bindings."""

from __future__ import annotations

from typing import Literal, Annotated
from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Header
from pydantic import BaseModel, Field

from apps.api.src.dependencies import get_strategy_authoring_services, get_trading_services
from apps.strategy_service.bootstrap import StrategyAuthoringServices
from apps.trading_service.bootstrap import TradingServices
from platforms.data_hub.domain.instrument import AssetClass
from platforms.shared.kernel.errors import DataHubError
from platforms.strategy_hub.domain.python_dsl import COMPILER_VERSION, validate_python_strategy


router = APIRouter(prefix="/v1/user-strategies", tags=["user-strategies"])


class CreateUserStrategyRequest(BaseModel):
    name: str = Field(min_length=1, max_length=120)


class SaveUserStrategyDraftRequest(BaseModel):
    source_text: str = Field(max_length=100_000)


class SetUserStrategyStateRequest(BaseModel):
    state: Literal["ACTIVE", "PAUSED", "ARCHIVED"]


class BindUserStrategyRequest(BaseModel):
    channel: Literal["RESEARCH", "PAPER", "LIVE"]
    connection_id: str | None = Field(default=None, max_length=80)
    account_binding_id: str | None = Field(default=None, max_length=80)
    # The scope is still compiler-checked.  Supplying it here lets the route
    # preflight reject a connector that cannot trade the strategy's market.
    asset_class: AssetClass | None = None


class EvaluationPosition(BaseModel):
    context_id: str = Field(default="research", min_length=1, max_length=80)
    version: str = Field(min_length=1, max_length=80)
    quantity: float = Field(default=0, ge=-1e12, le=1e12, allow_inf_nan=False)
    cash: float = Field(default=100_000, ge=0, le=1e18, allow_inf_nan=False)
    as_of: datetime | None = None
    pending_orders: list[Annotated[str, Field(max_length=80)]] = Field(default_factory=list, max_length=100)


class EvaluateUserStrategyRequest(BaseModel):
    snapshot_id: UUID
    as_of: datetime | None = None
    position: EvaluationPosition


@router.post("/{strategy_id}/revisions/{revision}/evaluate")
async def evaluate_user_strategy(strategy_id: UUID, revision: int, payload: EvaluateUserStrategyRequest,
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=8, max_length=160),
    services: StrategyAuthoringServices = Depends(get_strategy_authoring_services)) -> dict:
    if not services.evaluation_enabled or services.runtime is None:
        raise HTTPException(status_code=409, detail="Strategy evaluation requires an enabled PostgreSQL runtime")
    try:
        return {"run": await services.runtime.evaluate(str(strategy_id), revision,
            snapshot_id=str(payload.snapshot_id), as_of=payload.as_of,
            position=payload.position.model_dump(mode="json"), idempotency_key=idempotency_key)}
    except DataHubError:
        raise
    except ImportError as exc:
        raise HTTPException(status_code=503, detail="Strategy evaluation requires storage dependencies: install --extra storage") from exc
    except ValueError as exc:
        raise _http_error(exc) from exc


@router.get("/evaluation-runs/{run_id}")
async def get_user_strategy_evaluation(run_id: UUID,
    services: StrategyAuthoringServices = Depends(get_strategy_authoring_services)) -> dict:
    if services.runtime is None:
        raise HTTPException(status_code=409, detail="Strategy evaluation requires PostgreSQL persistence")
    run = await services.runtime.get(str(run_id))
    if run is None:
        raise HTTPException(status_code=404, detail="evaluation run was not found")
    return {"run": run}


def _http_error(error: ValueError) -> HTTPException:
    message = str(error)
    status = 404 if message in {"strategy was not found", "strategy revision was not found"} else 422
    return HTTPException(status_code=status, detail=message)


@router.get("")
async def list_user_strategies(
    services: StrategyAuthoringServices = Depends(get_strategy_authoring_services),
) -> dict[str, object]:
    return {"strategies": await services.authoring.list()}


@router.post("", status_code=201)
async def create_user_strategy(
    request: CreateUserStrategyRequest,
    services: StrategyAuthoringServices = Depends(get_strategy_authoring_services),
) -> dict[str, object]:
    try:
        return {"strategy": await services.authoring.create(request.name)}
    except ValueError as error:
        raise _http_error(error) from error


@router.get("/{strategy_id}")
async def get_user_strategy(
    strategy_id: str,
    services: StrategyAuthoringServices = Depends(get_strategy_authoring_services),
) -> dict[str, object]:
    value = await services.authoring.get(strategy_id)
    if value is None:
        raise HTTPException(status_code=404, detail="strategy was not found")
    return {"strategy": value}


@router.put("/{strategy_id}/draft")
async def save_user_strategy_draft(
    strategy_id: str,
    request: SaveUserStrategyDraftRequest,
    services: StrategyAuthoringServices = Depends(get_strategy_authoring_services),
) -> dict[str, object]:
    try:
        return {"strategy": await services.authoring.save_draft(strategy_id, request.source_text)}
    except ValueError as error:
        raise _http_error(error) from error


@router.post("/{strategy_id}/validate")
async def validate_user_strategy(
    strategy_id: str,
    services: StrategyAuthoringServices = Depends(get_strategy_authoring_services),
) -> dict[str, object]:
    try:
        strategy = await services.authoring.validate(strategy_id)
    except ValueError as error:
        raise _http_error(error) from error
    draft = strategy["draft"]
    return {
        "strategy": strategy,
        "validation": {
            "valid": draft["validation_state"] == "VALIDATED",
            "errors": draft["validation_errors"],
            "validation_hash": draft["validation_hash"],
            "compiler_id": "python_strategy_compiler",
            "compiler_version": COMPILER_VERSION,
        },
    }


@router.post("/{strategy_id}/publish")
async def publish_user_strategy(
    strategy_id: str,
    services: StrategyAuthoringServices = Depends(get_strategy_authoring_services),
) -> dict[str, object]:
    try:
        return {"strategy": await services.authoring.publish(strategy_id)}
    except ValueError as error:
        raise _http_error(error) from error


@router.patch("/{strategy_id}/state")
async def set_user_strategy_state(
    strategy_id: str,
    request: SetUserStrategyStateRequest,
    services: StrategyAuthoringServices = Depends(get_strategy_authoring_services),
) -> dict[str, object]:
    try:
        return {"strategy": await services.authoring.set_state(strategy_id, request.state)}
    except ValueError as error:
        raise _http_error(error) from error


@router.post("/{strategy_id}/revisions/{revision}/binding")
async def bind_user_strategy_route(
    strategy_id: str,
    revision: int,
    request: BindUserStrategyRequest,
    strategy_services: StrategyAuthoringServices = Depends(get_strategy_authoring_services),
    trading_services: TradingServices = Depends(get_trading_services),
) -> dict[str, object]:
    try:
        if request.channel == "RESEARCH":
            preview: dict[str, object] = {
                "valid": True,
                "channel": "RESEARCH",
                "reason": "research routes do not submit to a broker",
            }
        else:
            if not request.connection_id or not request.account_binding_id:
                raise ValueError("connection_id and account_binding_id are required for PAPER or LIVE")
            preview = await trading_services.connections.preview_route(
                request.connection_id, request.account_binding_id, request.asset_class
            )
            preview["channel"] = request.channel
        strategy = await strategy_services.authoring.set_binding(
            strategy_id,
            revision,
            request.channel,
            request.connection_id,
            request.account_binding_id,
            preview,
            "VALID",
        )
        return {"strategy": strategy, "route_preview": preview}
    except DataHubError:
        raise
    except ValueError as error:
        raise _http_error(error) from error


@router.post("/validate-source")
async def validate_user_strategy_source(request: SaveUserStrategyDraftRequest) -> dict[str, object]:
    """Editor-only lint endpoint; it never creates or modifies a strategy."""
    return {"validation": validate_python_strategy(request.source_text).to_dict()}
