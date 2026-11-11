from __future__ import annotations

from typing import Protocol

from typing import Any

from platforms.agent_trading_hub.domain.models import AnalysisRun, AnalysisSnapshot, RunEvent


class AgentRunRepository(Protocol):
    async def list_workspace_runs(self, workspace_id: str, *, limit: int = 20, offset: int = 0) -> dict[str, Any]: ...

    async def find_by_idempotency(self, workspace_id: str, idempotency_key: str) -> AnalysisRun | None: ...

    async def get(self, run_id: str) -> AnalysisRun | None: ...

    async def find_latest_completed(
        self,
        workspace_id: str,
        snapshot: AnalysisSnapshot,
    ) -> AnalysisRun | None: ...

    async def find_recent_completed(
        self,
        workspace_id: str,
        snapshot: AnalysisSnapshot,
        limit: int = 5,
    ) -> list[AnalysisRun]: ...

    async def save_snapshot(self, snapshot: AnalysisSnapshot) -> None: ...

    async def get_snapshot(self, snapshot_id: str) -> AnalysisSnapshot | None: ...

    async def create(self, run: AnalysisRun) -> None: ...

    async def save(self, run: AnalysisRun) -> None: ...

    async def append_event(self, event: RunEvent) -> None: ...

    async def list_events(self, run_id: str, after_event_id: str | None = None) -> list[RunEvent]: ...

    async def append_message(self, run_id: str, role: str, content: str) -> None: ...

    async def append_artifact(
        self,
        run_id: str,
        stage: str,
        artifact_kind: str,
        payload: dict[str, Any],
    ) -> None: ...

    async def close(self) -> None: ...
