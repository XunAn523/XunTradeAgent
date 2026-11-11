from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator

from fastapi import APIRouter, Depends, Query
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from apps.agent_service.bootstrap import AgentServices
from apps.api.src.dependencies import get_agent_services
from platforms.agent_trading_hub.application.resolve_analysis_input import (
    MAX_AGENT_SNAPSHOT_BAR_LIMIT,
    AnalysisInputRequest,
)
from platforms.agent_trading_hub.domain.models import RunMode
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


router = APIRouter(prefix="/v1", tags=["agent-research"])


class SnapshotRequest(BaseModel):
    provider_id: str = Field(min_length=1, max_length=80)
    instrument_id: str = Field(min_length=5, max_length=160)
    timeframe: CanonicalTimeframe
    bar_limit: int = Field(default=300, ge=1, le=MAX_AGENT_SNAPSHOT_BAR_LIMIT)
    include_forming_context: bool = True
    refresh: bool = False


class CreateRunRequest(BaseModel):
    mode: RunMode = RunMode.RESEARCH
    thread_id: str | None = Field(default=None, max_length=120)
    snapshot_id: str = Field(min_length=1, max_length=100)
    snapshot_hash: str = Field(min_length=32, max_length=128)
    objective: str = Field(min_length=3, max_length=1200)
    parent_run_id: str | None = Field(default=None, max_length=100)
    model_provider_id: str | None = Field(default=None, min_length=2, max_length=64)
    idempotency_key: str = Field(min_length=8, max_length=160)


class SteeringRequest(BaseModel):
    content: str = Field(min_length=1, max_length=1200)


@router.post("/data/snapshots")
async def create_snapshot(
    payload: SnapshotRequest,
    services: AgentServices = Depends(get_agent_services),
) -> dict[str, object]:
    asset_class = payload.instrument_id.split(":", 1)[0]
    input_gateway = services.input_factory.resolve(payload.provider_id, asset_class)
    snapshot = await input_gateway.resolve(
        AnalysisInputRequest(
            provider_id=payload.provider_id,
            instrument_id=payload.instrument_id,
            timeframe=payload.timeframe,
            bar_limit=payload.bar_limit,
            include_forming_context=payload.include_forming_context,
            refresh=payload.refresh,
        )
    )
    await services.runs.register_snapshot(snapshot)
    return {"snapshot": snapshot.to_dict()}


@router.get("/data/snapshots/{snapshot_id}/bars")
async def snapshot_bars(
    snapshot_id: str,
    services: AgentServices = Depends(get_agent_services),
) -> dict[str, object]:
    """Expose the exact normalized bars retained by the Agent input snapshot.

    The chart must show the same closed bars that flow into the Agent decision;
    an optional forming bar is visual context only and remains flagged as open.
    """
    snapshot = await services.runs.snapshot(snapshot_id)
    bars = [*snapshot.closed_bars]
    if snapshot.forming_bar is not None:
        bars.append(snapshot.forming_bar)
    return {
        "snapshot_id": snapshot.snapshot_id,
        "bars": [bar.to_dict() for bar in bars],
        "closed_bar_count": len(snapshot.closed_bars),
        "has_forming_context": snapshot.forming_bar is not None,
    }


@router.get("/workspaces/{workspace_id}/runs")
async def list_workspace_runs(workspace_id: str, limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0), services: AgentServices = Depends(get_agent_services)) -> dict[str, object]:
    return await services.runs.list_workspace_runs(workspace_id, limit=limit, offset=offset)


@router.post("/workspaces/{workspace_id}/runs")
async def create_run(
    workspace_id: str,
    payload: CreateRunRequest,
    services: AgentServices = Depends(get_agent_services),
) -> dict[str, object]:
    run, created = await services.runs.enqueue(
        workspace_id=workspace_id,
        thread_id=payload.thread_id,
        mode=payload.mode,
        snapshot_id=payload.snapshot_id,
        snapshot_hash=payload.snapshot_hash,
        objective=payload.objective,
        parent_run_id=payload.parent_run_id,
        model_provider_id=payload.model_provider_id,
        idempotency_key=payload.idempotency_key,
    )
    return {"created": created, "run": run.to_dict()}


@router.post("/workspaces/{workspace_id}/incremental-runs")
async def create_incremental_run(
    workspace_id: str,
    payload: CreateRunRequest,
    services: AgentServices = Depends(get_agent_services),
) -> dict[str, object]:
    """Data-platform trigger for a new closed K-line snapshot.

    When ``parent_run_id`` is omitted, the Agent locates the latest completed
    run for the same provider, canonical instrument, and timeframe, then passes
    the exact closed-bar delta and compact historical experience to both stages.
    """
    run, created = await services.runs.enqueue(
        workspace_id=workspace_id,
        thread_id=payload.thread_id,
        mode=payload.mode,
        snapshot_id=payload.snapshot_id,
        snapshot_hash=payload.snapshot_hash,
        objective=payload.objective,
        parent_run_id=payload.parent_run_id,
        model_provider_id=payload.model_provider_id,
        idempotency_key=payload.idempotency_key,
    )
    return {"created": created, "run": run.to_dict(), "trigger": "new_closed_bar"}


@router.get("/runs/{run_id}")
async def get_run(
    run_id: str,
    services: AgentServices = Depends(get_agent_services),
) -> dict[str, object]:
    return {"run": (await services.runs.get(run_id)).to_dict()}


@router.post("/runs/{run_id}/steer")
async def steer_run(
    run_id: str,
    payload: SteeringRequest,
    services: AgentServices = Depends(get_agent_services),
) -> dict[str, object]:
    return {"run": (await services.runs.steer(run_id, payload.content)).to_dict()}


@router.get("/runs/{run_id}/events")
async def run_events(
    run_id: str,
    after: str | None = None,
    services: AgentServices = Depends(get_agent_services),
) -> StreamingResponse:
    async def stream() -> AsyncIterator[str]:
        cursor = after
        while True:
            events = await services.runs.events(run_id, cursor)
            for event in events:
                cursor = event.event_id
                payload = json.dumps(event.to_dict(), ensure_ascii=False, separators=(",", ":"))
                yield f"id: {event.event_id}\nevent: {event.event_type}\ndata: {payload}\n\n"

            run = await services.runs.get(run_id)
            if run.state.value in {"completed", "failed", "cancelled"}:
                yield ": end-of-stream\n\n"
                return
            # Keep the connection open while a remote provider is analysing;
            # this avoids fabricated progress timers in the frontend.
            yield ": keep-alive\n\n"
            await asyncio.sleep(0.25)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/capabilities")
async def capabilities(services: AgentServices = Depends(get_agent_services)) -> dict[str, object]:
    model_providers: list[dict[str, object]] = [
        {
            "provider_id": "deterministic",
            "adapter": "pa_deterministic",
            "capabilities": {
                "streaming": "NONE",
                "tool_loop": "SERVER_ORCHESTRATED",
                "visible_output": "FINAL_ONLY",
            },
            "credential_configured": True,
        }
    ]
    if services._model_providers is not None:
        model_providers.extend(services._model_providers.summaries())
    return {
        "sources": [profile.to_dict() for profile in services.inputs.profiles()],
        "replay_catalog":services.inputs.replay_catalog(),
        "model_providers": model_providers,
        "active_model_provider_id": services.active_model_provider_id,
        "skills": [
            {
                "name": "price-action-decision",
                "kind": "skill",
                "allowed_tools": ["market.snapshot"],
                "output": "MarketDiagnosis, TradeDecision, TradeSignal draft",
            }
        ],
        "mcp": [
            {"name": "market.snapshot", "creates_order": False},
            {"name": "agent.incremental_analysis", "creates_order": False},
            {"name": "factor.signal", "creates_order": False, "status": "reserved"},
            {"name": "trading.create_intent", "creates_order": False, "status": "reserved"},
            {"name": "trading.precheck", "creates_order": False, "status": "reserved"},
            {"name": "trading.submit_intent", "creates_order": True, "status": "reserved"},
        ],
    }
