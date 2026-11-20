"""Provider-neutral, two-stage analysis engine contract.

The contract deliberately accepts canonical Agent snapshots and returns only
canonical diagnosis/decision payloads.  It lets a PA-style deterministic engine
and an OpenAI-compatible LLM engine coexist without coupling the Agent hub to a
desktop GUI, a raw provider payload, or a broker SDK.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from collections.abc import Awaitable, Callable
from typing import Any, Literal, Protocol

from platforms.agent_trading_hub.domain.models import AnalysisSnapshot


@dataclass(frozen=True, slots=True)
class IncrementalAnalysisContext:
    """Auditable context carried from the preceding completed run."""

    parent_run_id: str | None = None
    new_closed_bar_count: int = 0
    previous_diagnosis: dict[str, Any] | None = None
    previous_decision: dict[str, Any] | None = None
    strategy_context: tuple[str, ...] = ()
    strategy_definitions: tuple[dict[str, Any], ...] = ()
    experience_entries: tuple[dict[str, Any], ...] = ()
    account_context: dict[str,Any]|None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "parent_run_id": self.parent_run_id,
            "new_closed_bar_count": self.new_closed_bar_count,
            "has_previous_diagnosis": self.previous_diagnosis is not None,
            "has_previous_decision": self.previous_decision is not None,
            "strategy_context": list(self.strategy_context),
            "strategy_definitions": list(self.strategy_definitions),
            "experience_entry_count": len(self.experience_entries),
            **({'account_context':self.account_context} if self.account_context is not None else {}),
        }


@dataclass(frozen=True, slots=True)
class EngineStageResult:
    """Normalized stage payload plus replayable engine audit artifacts."""

    payload: dict[str, Any]
    audit: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class EngineStreamDelta:
    """A display-safe, provider-emitted stage-output fragment.

    ``content`` is the model's visible response stream (normally the required
    structured JSON).  Hidden model scratchpad / chain-of-thought is never
    represented by this contract or forwarded to clients.
    """

    channel: Literal["content"]
    text: str


EngineProgressCallback = Callable[[EngineStreamDelta], Awaitable[None]]


class TwoStageAnalysisEngine(Protocol):
    """PA-compatible two-stage engine boundary used by ``RunAnalysis``."""

    engine_id: str

    async def diagnose(
        self,
        snapshot: AnalysisSnapshot,
        objective: str,
        context: IncrementalAnalysisContext,
        on_progress: EngineProgressCallback | None = None,
    ) -> EngineStageResult: ...

    async def decide(
        self,
        snapshot: AnalysisSnapshot,
        objective: str,
        diagnosis: dict[str, Any],
        context: IncrementalAnalysisContext,
        on_progress: EngineProgressCallback | None = None,
    ) -> EngineStageResult: ...


class NamedAnalysisEngineResolver(Protocol):
    """Resolves a configured model provider without exposing its credential."""

    def resolve(self, provider_id: str) -> TwoStageAnalysisEngine: ...

    def summaries(self) -> list[dict[str, object]]: ...
