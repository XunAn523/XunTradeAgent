"""Immutable version-specific reports, separate from legacy MVP reports."""
from uuid import UUID
import json

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import Response

from platforms.trading_hub.adapters.backtest_repository import BacktestConflict
from platforms.trading_hub.domain.backtest import BACKTEST_VERSION
from platforms.trading_hub.domain.backtest_contracts import BacktestRequest


router = APIRouter(prefix="/v1/versioned-backtests",tags=["versioned-backtests"])


def repository(request: Request):
    value = request.app.state.backtest_repository
    if value is None:
        raise HTTPException(status_code=409,detail="Versioned backtests require PostgreSQL and the independent worker")
    return value


@router.get("/capabilities")
async def capabilities():
    return {"contract_version":"versioned-backtest-v1","engine_version":BACKTEST_VERSION,
        "modes":["FACTOR","USER_STRATEGY"],"market":"CN_MAIN_BOARD_DAILY","maximum_bars":10000,
        "execution":"independent-worker","scopes":["FACTOR_HOLDOUT_REPLAY","EXPLORATORY"],
        "holdout_replay_is_new_independent_test":False,"maximum_attempts":3,
        "per_attempt_budget":{"prepare_seconds":15,"compute_seconds":30,"reauthorize_seconds":15,"memory_mb":512,"strategy_operations":2000000}}


@router.post("",status_code=202)
async def create(payload: BacktestRequest,key: str = Header(alias="Idempotency-Key",min_length=8,max_length=160),repo=Depends(repository)):
    try:
        return {"run":await repo.create(payload,key)}
    except BacktestConflict as exc:
        raise HTTPException(status_code=409,detail=str(exc)) from exc


@router.get("")
async def list_runs(offset: int=Query(default=0,ge=0,le=100000),limit: int=Query(default=20,ge=1,le=100),repo=Depends(repository)):
    return await repo.list(offset,limit)


@router.get("/{run_id}")
async def get(run_id: UUID,include_report: bool=True,repo=Depends(repository)):
    try:
        value = await repo.get(str(run_id),include_report=include_report)
    except BacktestConflict as exc:
        raise HTTPException(status_code=409,detail=str(exc)) from exc
    if value is None:
        raise HTTPException(status_code=404,detail="Backtest was not found")
    return {"run":value}


@router.post("/{run_id}/cancel")
async def cancel(run_id: UUID,repo=Depends(repository)):
    value = await repo.cancel(str(run_id))
    if value is None:
        raise HTTPException(status_code=404,detail="Backtest was not found")
    return {"run":value}


@router.get("/{run_id}/attempts")
async def attempts(run_id: UUID,repo=Depends(repository)):
    if await repo.get(str(run_id),include_report=False) is None:
        raise HTTPException(status_code=404,detail="Backtest was not found")
    return {"items":await repo.attempts(str(run_id))}


@router.get("/{run_id}/report")
async def download_report(run_id: UUID,repo=Depends(repository)):
    try:
        value = await repo.get(str(run_id))
    except BacktestConflict as exc:
        raise HTTPException(status_code=409,detail=str(exc)) from exc
    if value is None:
        raise HTTPException(status_code=404,detail="Backtest was not found")
    if value["state"] != "SUCCEEDED":
        raise HTTPException(status_code=409,detail="Backtest has no completed report")
    raw = json.dumps({"run_id":value["run_id"],"report_hash":value["result_hash"],"report":value["report"]},
        sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)
    return Response(raw,media_type="application/json",headers={"Content-Disposition":f'attachment; filename="backtest-{run_id}.json"'})
