from __future__ import annotations

import asyncio
from copy import deepcopy

from platforms.agent_trading_hub.domain.models import AnalysisRun, RunEvent


class InMemoryAgentRunRepository:
    """Deterministic repository for tests and no-database local development."""

    def __init__(self) -> None:
        self._runs: dict[str, AnalysisRun] = {}
        self._idempotency: dict[tuple[str, str], str] = {}
        self._events: dict[str, list[RunEvent]] = {}
        self._messages: dict[str, list[tuple[str, str]]] = {}
        self._lock = asyncio.Lock()

    async def find_by_idempotency(self, workspace_id: str, idempotency_key: str) -> AnalysisRun | None:
        async with self._lock:
            run_id = self._idempotency.get((workspace_id, idempotency_key))
            return deepcopy(self._runs[run_id]) if run_id is not None else None

    async def get(self, run_id: str) -> AnalysisRun | None:
        async with self._lock:
            run = self._runs.get(run_id)
            return deepcopy(run) if run is not None else None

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

    async def close(self) -> None:
        return None
