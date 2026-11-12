"""Durable market snapshot API; research never receives provider raw payloads."""

from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, Field

from apps.api.src.dependencies import get_snapshot_services
from apps.snapshot_service.bootstrap import SnapshotServices
from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


router = APIRouter(prefix="/v1/market/snapshots", tags=["market-snapshots"])


class CreateSnapshotRequest(BaseModel):
    provider_id: str = Field(min_length=1, max_length=80)
    instrument_id: str = Field(min_length=1, max_length=160)
    timeframe: CanonicalTimeframe
    min_bars: int = Field(default=500, ge=1, le=50_000)
    max_bars: int = Field(default=50_000, ge=1, le=50_000)
    start_at: datetime | None = None
    end_at: datetime | None = None


class RetireSnapshotRequest(BaseModel):
    reason: str = Field(min_length=3, max_length=500)


@router.post("")
async def create_snapshot(
    payload: CreateSnapshotRequest,
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=8, max_length=160),
    services: SnapshotServices = Depends(get_snapshot_services),
) -> dict[str, object]:
    try:
        return await services.snapshots.create(
            SnapshotRequest(
                provider_id=payload.provider_id,
                instrument_id=payload.instrument_id,
                timeframe=payload.timeframe,
                min_bars=payload.min_bars,
                max_bars=payload.max_bars,
                start_at=payload.start_at,
                end_at=payload.end_at,
            ),
            idempotency_key=idempotency_key,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/{snapshot_id}")
async def get_snapshot(
    snapshot_id: str,
    services: SnapshotServices = Depends(get_snapshot_services),
) -> dict[str, object]:
    result = await services.snapshots.get(snapshot_id)
    if result is None:
        raise HTTPException(status_code=404, detail="snapshot not found")
    return result


@router.post("/{snapshot_id}/retire")
async def retire_snapshot(
    snapshot_id: str,
    payload: RetireSnapshotRequest,
    services: SnapshotServices = Depends(get_snapshot_services),
) -> dict[str, object]:
    try:
        return await services.snapshots.retire(snapshot_id, reason=payload.reason)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
