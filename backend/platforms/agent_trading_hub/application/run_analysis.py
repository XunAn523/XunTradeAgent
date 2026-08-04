from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from platforms.agent_trading_hub.adapters.pa_agent.price_action_adapter import PAAgentPriceActionAdapter
from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
from platforms.agent_trading_hub.domain.models import AnalysisRun, RunEvent, RunMode, RunState
from platforms.agent_trading_hub.ports.run_repository import AgentRunRepository
from platforms.shared.kernel.errors import (
    AgentRunNotFoundError,
    AgentRunStateConflictError,
    AgentSnapshotHashMismatchError,
    AgentSnapshotNotFoundError,
    AgentSourceCapabilityError,
    DataHubError,
)
from platforms.shared.kernel.ids import new_uuid7


class RunAnalysis:
    """Transactional two-stage Agent workflow with append-only frontend events."""

    _terminal_states = frozenset({RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED})

    def __init__(
        self,
        inputs: AnalysisInputGateway,
        repository: AgentRunRepository,
        engine: PAAgentPriceActionAdapter | None = None,
    ) -> None:
        self._inputs = inputs
        self._repository = repository
        self._engine = engine or PAAgentPriceActionAdapter()

    async def start(
        self,
        *,
        workspace_id: str,
        thread_id: str | None,
        mode: RunMode,
        snapshot_id: str,
        snapshot_hash: str,
        objective: str,
        idempotency_key: str,
        parent_run_id: str | None = None,
    ) -> tuple[AnalysisRun, bool]:
        existing = await self._repository.find_by_idempotency(workspace_id, idempotency_key)
        if existing is not None:
            return existing, False
        snapshot = self._inputs.get(snapshot_id)
        if snapshot is None:
            raise AgentSnapshotNotFoundError("Snapshot is not available in the active Agent session")
        if snapshot.snapshot_hash != snapshot_hash:
            raise AgentSnapshotHashMismatchError("Snapshot hash does not match the validated snapshot")
        if mode not in snapshot.profile.allowed_run_modes:
            raise AgentSourceCapabilityError(
                f"Source profile '{snapshot.profile.profile}' does not allow '{mode.value}' runs"
            )
        now = datetime.now(timezone.utc)
        run = AnalysisRun(
            run_id=new_uuid7(),
            workspace_id=workspace_id,
            thread_id=thread_id,
            mode=mode,
            objective=objective.strip(),
            idempotency_key=idempotency_key,
            correlation_id=new_uuid7(),
            snapshot=snapshot,
            state=RunState.CREATED,
            created_at=now,
            updated_at=now,
            parent_run_id=parent_run_id,
        )
        await self._repository.create(run)
        await self._emit(run, "plan_updated", {"objective": run.objective})
        try:
            await self._transition(run, RunState.QUEUED)
            await self._transition(run, RunState.LOADING_SNAPSHOT)
            await self._emit(run, "tool_started", {"tool": "market.snapshot"})
            await self._emit(
                run,
                "tool_completed",
                {"tool": "market.snapshot", "snapshot": snapshot.to_dict()},
            )
            await self._transition(run, RunState.DIAGNOSING)
            await self._emit(run, "tool_started", {"tool": "price-action-decision.stage1"})
            outcome = self._engine.evaluate(snapshot, run.objective)
            run.diagnosis = outcome.diagnosis
            run.updated_at = datetime.now(timezone.utc)
            await self._repository.save(run)
            await self._emit(run, "decision_updated", {"stage": "stage1", "diagnosis": run.diagnosis})
            await self._emit(run, "tool_completed", {"tool": "price-action-decision.stage1"})
            await self._transition(run, RunState.DECIDING)
            await self._emit(run, "tool_started", {"tool": "price-action-decision.stage2"})
            run.decision = outcome.decision
            run.signal = self._signal_for_run(run, outcome.signal_draft)
            run.updated_at = datetime.now(timezone.utc)
            await self._repository.save(run)
            await self._emit(run, "decision_updated", {"stage": "stage2", "decision": run.decision})
            await self._emit(run, "artifact_created", {"kind": "trade_signal", "signal": run.signal})
            await self._emit(run, "tool_completed", {"tool": "price-action-decision.stage2"})
            await self._transition(run, RunState.COMPLETED)
            await self._emit(run, "run_completed", {"state": run.state.value})
        except Exception as exc:
            error = self._error_payload(exc)
            run.state = RunState.FAILED
            run.error = error
            run.updated_at = datetime.now(timezone.utc)
            await self._repository.save(run)
            await self._emit(run, "run_failed", error)
            if isinstance(exc, DataHubError):
                raise
        return run, True

    async def get(self, run_id: str) -> AnalysisRun:
        run = await self._repository.get(run_id)
        if run is None:
            raise AgentRunNotFoundError(f"Run '{run_id}' does not exist")
        return run

    async def events(self, run_id: str, after_event_id: str | None = None) -> list[RunEvent]:
        await self.get(run_id)
        return await self._repository.list_events(run_id, after_event_id)

    async def steer(self, run_id: str, content: str) -> AnalysisRun:
        run = await self.get(run_id)
        if run.state in self._terminal_states:
            raise AgentRunStateConflictError("A completed Agent run is immutable; create an incremental child run")
        await self._repository.append_message(run_id, "user", content)
        await self._emit(run, "plan_updated", {"steering": content})
        return run

    async def _transition(self, run: AnalysisRun, state: RunState) -> None:
        run.state = state
        run.updated_at = datetime.now(timezone.utc)
        await self._repository.save(run)
        await self._emit(run, "phase_changed", {"state": state.value})

    async def _emit(self, run: AnalysisRun, event_type: str, payload: dict[str, Any]) -> None:
        previous = await self._repository.list_events(run.run_id)
        await self._repository.append_event(
            RunEvent(
                event_id=new_uuid7(),
                run_id=run.run_id,
                sequence=len(previous) + 1,
                timestamp=datetime.now(timezone.utc),
                event_type=event_type,
                correlation_id=run.correlation_id,
                payload=payload,
            )
        )

    @staticmethod
    def _signal_for_run(run: AnalysisRun, draft: dict[str, Any]) -> dict[str, Any]:
        if run.snapshot.profile.profile == "LIVE_OBSERVATION":
            status = "observation_only"
        elif run.mode is RunMode.PAPER:
            status = "paper_candidate"
        else:
            status = "research_only"
        return {
            "signal_id": new_uuid7(),
            "run_id": run.run_id,
            "snapshot_id": run.snapshot.snapshot_id,
            "snapshot_hash": run.snapshot.snapshot_hash,
            "source_profile": run.snapshot.profile.profile,
            "replayability": run.snapshot.profile.replayability.value,
            "instrument_id": run.snapshot.instrument_id,
            "instrument_spec_version": "unresolved-mvp",
            "decision_policy_version": "pa-price-action-mvp-v1",
            "strategy_version": None,
            "risk_budget": {"amount": "2000.00", "currency": "CNY"},
            "status": status,
            **draft,
        }

    @staticmethod
    def _error_payload(error: Exception) -> dict[str, str]:
        if isinstance(error, DataHubError):
            return {"code": error.code, "message": str(error)}
        return {"code": "INTERNAL_ERROR", "message": "Agent analysis did not complete"}
