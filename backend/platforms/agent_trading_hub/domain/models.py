from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar


class AnalysisMode(StrEnum):
    REPLAY_DECISION = "REPLAY_DECISION"
    LIVE_OBSERVATION = "LIVE_OBSERVATION"
    LIVE_VERIFIED = "LIVE_VERIFIED"


class Replayability(StrEnum):
    REPLAYABLE = "REPLAYABLE"
    EPHEMERAL = "EPHEMERAL"


class RunMode(StrEnum):
    RESEARCH = "research"
    PAPER = "paper"


class RunState(StrEnum):
    CREATED = "created"
    QUEUED = "queued"
    LOADING_SNAPSHOT = "loading_snapshot"
    DIAGNOSING = "diagnosing"
    DECIDING = "deciding"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass(frozen=True, slots=True)
class AnalysisSourceProfile:
    provider_id: str
    profile: str
    analysis_mode: AnalysisMode
    replayability: Replayability
    allowed_run_modes: frozenset[RunMode]
    allow_forming_context: bool
    allow_factor_signal: bool
    allow_order_intent: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "provider_id": self.provider_id,
            "source_profile": self.profile,
            "analysis_mode": self.analysis_mode.value,
            "replayability": self.replayability.value,
            "allowed_run_modes": sorted(item.value for item in self.allowed_run_modes),
            "allow_forming_context": self.allow_forming_context,
            "allow_factor_signal": self.allow_factor_signal,
            "allow_order_intent": self.allow_order_intent,
        }


@dataclass(frozen=True, slots=True)
class AnalysisSnapshot:
    snapshot_id: str
    snapshot_hash: str
    input_hash: str
    profile: AnalysisSourceProfile
    instrument_id: str
    asset_class: str
    venue_id: str
    timeframe: str
    as_of: datetime
    observed_at: datetime
    cache_state: str
    quality_status: str
    symbol_mapping_version: str
    transformer_version: str
    closed_bars: tuple[CanonicalMarketBar, ...]
    forming_bar: CanonicalMarketBar | None = None
    fixture_version: str | None = None
    artifact_sha256: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "snapshot_id": self.snapshot_id,
            "snapshot_hash": self.snapshot_hash,
            "input_hash": self.input_hash,
            **self.profile.to_dict(),
            "instrument_id": self.instrument_id,
            "asset_class": self.asset_class,
            "venue_id": self.venue_id,
            "timeframe": self.timeframe,
            "as_of": self.as_of.isoformat(),
            "observed_at": self.observed_at.isoformat(),
            "cache_state": self.cache_state,
            "quality_status": self.quality_status,
            "symbol_mapping_version": self.symbol_mapping_version,
            "transformer_version": self.transformer_version,
            "closed_bar_count": len(self.closed_bars),
            "has_forming_context": self.forming_bar is not None,
            "fixture_version": self.fixture_version,
            "artifact_sha256": self.artifact_sha256,
        }


@dataclass(slots=True)
class AnalysisRun:
    run_id: str
    workspace_id: str
    thread_id: str | None
    mode: RunMode
    objective: str
    idempotency_key: str
    correlation_id: str
    snapshot: AnalysisSnapshot
    state: RunState
    created_at: datetime
    updated_at: datetime
    parent_run_id: str | None = None
    model_provider_id: str = "deterministic"
    diagnosis: dict[str, Any] | None = None
    decision: dict[str, Any] | None = None
    signal: dict[str, Any] | None = None
    error: dict[str, str] | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "workspace_id": self.workspace_id,
            "thread_id": self.thread_id,
            "mode": self.mode.value,
            "objective": self.objective,
            "correlation_id": self.correlation_id,
            "state": self.state.value,
            "parent_run_id": self.parent_run_id,
            "model_provider_id": self.model_provider_id,
            "snapshot": self.snapshot.to_dict(),
            "diagnosis": self.diagnosis,
            "decision": self.decision,
            "signal": self.signal,
            "error": self.error,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass(frozen=True, slots=True)
class RunEvent:
    event_id: str
    run_id: str
    sequence: int
    timestamp: datetime
    event_type: str
    correlation_id: str
    payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        return {
            "event_id": self.event_id,
            "run_id": self.run_id,
            "sequence": self.sequence,
            "timestamp": self.timestamp.isoformat(),
            "type": self.event_type,
            "correlation_id": self.correlation_id,
            "payload": self.payload,
        }
