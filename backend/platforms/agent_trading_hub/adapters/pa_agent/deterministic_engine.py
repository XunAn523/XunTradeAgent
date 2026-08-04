"""Deterministic PA fallback behind the same true two-stage engine contract."""

from __future__ import annotations

from platforms.agent_trading_hub.adapters.pa_agent.price_action_adapter import PAAgentPriceActionAdapter
from platforms.agent_trading_hub.domain.models import AnalysisSnapshot
from platforms.agent_trading_hub.ports.analysis_engine import (
    EngineProgressCallback,
    EngineStageResult,
    IncrementalAnalysisContext,
)


class DeterministicPAEngine:
    """Safe default when an LLM provider is not configured.

    It intentionally calls the PA-compatible calculation separately for each
    stage so orchestration, audit, validation, and later LLM replacement all
    retain the same two-stage lifecycle.
    """

    engine_id = "pa_deterministic_v2"

    def __init__(self, adapter: PAAgentPriceActionAdapter | None = None) -> None:
        self._adapter = adapter or PAAgentPriceActionAdapter()

    async def diagnose(
        self,
        snapshot: AnalysisSnapshot,
        objective: str,
        context: IncrementalAnalysisContext,
        on_progress: EngineProgressCallback | None = None,
    ) -> EngineStageResult:
        del on_progress
        outcome = self._adapter.evaluate(snapshot, objective)
        return EngineStageResult(
            payload=outcome.diagnosis,
            audit={
                "engine_id": self.engine_id,
                "mode": "deterministic",
                "closed_bar_count": len(snapshot.closed_bars),
                "incremental": context.to_dict(),
            },
        )

    async def decide(
        self,
        snapshot: AnalysisSnapshot,
        objective: str,
        diagnosis: dict[str, object],
        context: IncrementalAnalysisContext,
        on_progress: EngineProgressCallback | None = None,
    ) -> EngineStageResult:
        del on_progress
        outcome = self._adapter.evaluate(snapshot, objective)
        return EngineStageResult(
            payload={**outcome.decision, "engine_id": self.engine_id},
            audit={
                "engine_id": self.engine_id,
                "mode": "deterministic",
                "strategy_context": list(context.strategy_context),
                "experience_entry_count": len(context.experience_entries),
            },
        )
