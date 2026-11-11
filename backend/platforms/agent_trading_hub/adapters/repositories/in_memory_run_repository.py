from __future__ import annotations

import asyncio
from copy import deepcopy
from typing import Any

from platforms.agent_trading_hub.domain.models import AnalysisRun, AnalysisSnapshot, RunEvent, RunState


class InMemoryAgentRunRepository:
    """Deterministic repository for tests and no-database local development."""

    def __init__(self) -> None:
        self._runs: dict[str, AnalysisRun] = {}
        self._idempotency: dict[tuple[str, str], str] = {}
        self._events: dict[str, list[RunEvent]] = {}
        self._messages: dict[str, list[tuple[str, str]]] = {}
        self._snapshots: dict[str, AnalysisSnapshot] = {}
        self._artifacts: dict[str, list[dict[str, Any]]] = {}
        self._lock = asyncio.Lock()

    async def find_by_idempotency(self, workspace_id: str, idempotency_key: str) -> AnalysisRun | None:
        async with self._lock:
            run_id = self._idempotency.get((workspace_id, idempotency_key))
            return deepcopy(self._runs[run_id]) if run_id is not None else None

    async def get(self, run_id: str) -> AnalysisRun | None:
        async with self._lock:
            run = self._runs.get(run_id)
            return deepcopy(run) if run is not None else None

    async def list_workspace_runs(self, workspace_id: str, *, limit: int = 20, offset: int = 0) -> dict[str, Any]:
        async with self._lock:
            matches = sorted((run for run in self._runs.values() if run.workspace_id == workspace_id),
                key=lambda run: (run.updated_at, run.run_id), reverse=True)
            items = [{"run_id": run.run_id, "state": run.state.value, "created_at": run.created_at.isoformat(),
                "updated_at": run.updated_at.isoformat(), "model_provider_id": run.model_provider_id,
                "instrument_id": run.snapshot.instrument_id, "provider_id": run.snapshot.profile.provider_id,
                "timeframe": run.snapshot.timeframe} for run in matches[offset:offset+limit]]
            return {"items": items, "total": len(matches), "limit": limit, "offset": offset}

    async def find_latest_completed(
        self,
        workspace_id: str,
        snapshot: AnalysisSnapshot,
    ) -> AnalysisRun | None:
        recent = await self.find_recent_completed(workspace_id, snapshot, limit=1)
        return recent[0] if recent else None

    async def find_recent_completed(
        self,
        workspace_id: str,
        snapshot: AnalysisSnapshot,
        limit: int = 5,
    ) -> list[AnalysisRun]:
        async with self._lock:
            matches = [
                run
                for run in self._runs.values()
                if run.workspace_id == workspace_id
                and run.state is RunState.COMPLETED
                and run.snapshot.instrument_id == snapshot.instrument_id
                and run.snapshot.timeframe == snapshot.timeframe
                and run.snapshot.profile.provider_id == snapshot.profile.provider_id
            ]
            ordered = sorted(matches, key=lambda run: run.created_at, reverse=True)
            return deepcopy(ordered[: max(1, limit)])

    async def save_snapshot(self, snapshot: AnalysisSnapshot) -> None:
        async with self._lock:
            self._snapshots[snapshot.snapshot_id] = deepcopy(snapshot)

    async def get_snapshot(self, snapshot_id: str) -> AnalysisSnapshot | None:
        async with self._lock:
            snapshot = self._snapshots.get(snapshot_id)
            return deepcopy(snapshot) if snapshot is not None else None

    async def create(self, run: AnalysisRun) -> None:
        async with self._lock:
            self._runs[run.run_id] = deepcopy(run)
            self._idempotency[(run.workspace_id, run.idempotency_key)] = run.run_id

    async def save(self, run: AnalysisRun) -> None:
        async with self._lock:
            self._runs[run.run_id] = deepcopy(run)

    async def append_event(self, event: RunEvent) -> None:
        async with self._lock:
            events = self._events.setdefault(event.run_id, [])
            if any(item.event_id == event.event_id for item in events):
                return
            events.append(deepcopy(event))

    async def list_events(self, run_id: str, after_event_id: str | None = None) -> list[RunEvent]:
        async with self._lock:
            events = list(self._events.get(run_id, []))
            if after_event_id is None:
                return deepcopy(events)
            for index, event in enumerate(events):
                if event.event_id == after_event_id:
                    return deepcopy(events[index + 1 :])
            return deepcopy(events)

    async def append_message(self, run_id: str, role: str, content: str) -> None:
        async with self._lock:
            self._messages.setdefault(run_id, []).append((role, content))

    async def append_artifact(
        self,
        run_id: str,
        stage: str,
        artifact_kind: str,
        payload: dict[str, Any],
    ) -> None:
        async with self._lock:
            self._artifacts.setdefault(run_id, []).append(
                {
                    "stage": stage,
                    "artifact_kind": artifact_kind,
                    "payload": deepcopy(payload),
                }
            )

    async def close(self) -> None:
        return None
