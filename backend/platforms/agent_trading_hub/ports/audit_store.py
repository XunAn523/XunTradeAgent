"""Durable, human-inspectable audit artifact boundary."""

from __future__ import annotations

from typing import Any, Protocol

from platforms.agent_trading_hub.domain.models import AnalysisSnapshot


class AgentAuditStore(Protocol):
    async def save_snapshot(self, snapshot: AnalysisSnapshot) -> None: ...

    async def append_artifact(
        self,
        run_id: str,
        stage: str,
        artifact_kind: str,
        payload: dict[str, Any],
    ) -> None: ...


class NullAgentAuditStore:
    async def save_snapshot(self, snapshot: AnalysisSnapshot) -> None:
        return None

    async def append_artifact(
        self,
        run_id: str,
        stage: str,
        artifact_kind: str,
        payload: dict[str, Any],
    ) -> None:
        return None
