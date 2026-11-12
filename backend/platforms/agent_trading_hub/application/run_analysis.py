from __future__ import annotations

import asyncio
import hashlib
import json
import os
from dataclasses import asdict
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any

from platforms.agent_trading_hub.adapters.pa_agent.deterministic_engine import DeterministicPAEngine
from platforms.agent_trading_hub.application.analysis_validation import (
    validate_decision,
    validate_diagnosis,
)
from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
from platforms.agent_trading_hub.application.strategy_routing import StrategyRouter
from platforms.agent_trading_hub.ports.audit_store import AgentAuditStore, NullAgentAuditStore
from platforms.agent_trading_hub.domain.models import AnalysisRun, AnalysisSnapshot, RunEvent, RunMode, RunState
from platforms.agent_trading_hub.ports.analysis_engine import (
    EngineStreamDelta,
    IncrementalAnalysisContext,
    NamedAnalysisEngineResolver,
    TwoStageAnalysisEngine,
)
from platforms.agent_trading_hub.ports.run_repository import AgentRunRepository
from platforms.shared.kernel.errors import (
    AgentRunNotFoundError,
    AgentRunStateConflictError,
    AgentSnapshotHashMismatchError,
    AgentSnapshotNotFoundError,
    AgentSourceCapabilityError,
    AgentModelProviderNotFoundError,
    DataHubError,
)
from platforms.shared.kernel.ids import new_uuid7


class _StageStreamPublisher:
    """Coalesce provider fragments into durable, UI-ready live events."""

    def __init__(self, service: "RunAnalysis", run: AnalysisRun, stage: str) -> None:
        self._service = service
        self._run = run
        self._stage = stage
        self._parts: list[str] = []
        self._size = 0
        self._sequence = 0

    async def __call__(self, delta: EngineStreamDelta) -> None:
        self._parts.append(delta.text)
        self._size += len(delta.text)
        # Persist meaningful packets rather than one DB row per token.  A
        # newline normally closes a JSON field; a size bound keeps slow streams
        # visibly alive even when the provider emits long fragments.
        if self._size >= 96 or "\n" in delta.text:
            await self.flush()

    async def flush(self) -> None:
        if not self._parts:
            return
        self._sequence += 1
        content = "".join(self._parts)
        self._parts.clear()
        self._size = 0
        await self._service._emit(
            self._run,
            "model_stream",
            {
                "stage": self._stage,
                "channel": "structured_output",
                "sequence": self._sequence,
                "content": content,
            },
        )


class RunAnalysis:
    """Auditable two-stage Agent workflow over canonical data snapshots.

    A run never hands a raw provider response to an engine.  Its input snapshot
    is content-hashed, persisted before analysis, and reused as the sole Stage 1
    / Stage 2 evidence source.  The engine can be a deterministic PA fallback
    or a configured OpenAI-compatible two-stage LLM implementation.
    """

    _terminal_states = frozenset({RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED})

    def __init__(
        self,
        inputs: AnalysisInputGateway,
        repository: AgentRunRepository,
        engine: TwoStageAnalysisEngine | None = None,
        model_provider_resolver: NamedAnalysisEngineResolver | None = None,
        default_model_provider_id: str = "deterministic",
        strategy_router: StrategyRouter | None = None,
        audit_store: AgentAuditStore | None = None,
    ) -> None:
        self._inputs = inputs
        self._repository = repository
        self._deterministic_engine = DeterministicPAEngine()
        self._engine = engine or self._deterministic_engine
        self._model_provider_resolver = model_provider_resolver
        self._default_model_provider_id = default_model_provider_id
        self._strategy_router = strategy_router or StrategyRouter()
        self._audit_store = audit_store or NullAgentAuditStore()
        # Keep strong references to locally scheduled work.  Without this a
        # request-scoped task could be collected before a remote model returns.
        self._background_tasks: set[asyncio.Task[None]] = set()

    async def register_snapshot(self, snapshot: AnalysisSnapshot) -> None:
        """Persist input evidence as soon as it is materialized by Data Hub."""
        await self._repository.save_snapshot(snapshot)
        await self._inputs.remember(snapshot)
        await self._audit_store.save_snapshot(snapshot)

    async def snapshot(self, snapshot_id: str) -> AnalysisSnapshot:
        cached = await self._inputs.get(snapshot_id)
        if cached is not None:
            return cached
        snapshot = await self._repository.get_snapshot(snapshot_id)
        if snapshot is None:
            raise AgentSnapshotNotFoundError(f"Snapshot '{snapshot_id}' does not exist")
        await self._inputs.remember(snapshot)
        return snapshot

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
        model_provider_id: str | None = None,
    ) -> tuple[AnalysisRun, bool]:
        """Run an analysis synchronously.

        This remains useful for direct application callers and focused tests.
        HTTP endpoints use :meth:`enqueue` so a slow model never blocks the UI
        from receiving the run id and its live audit events.
        """
        run, created, engine = await self._prepare_run(
            workspace_id=workspace_id,
            thread_id=thread_id,
            mode=mode,
            snapshot_id=snapshot_id,
            snapshot_hash=snapshot_hash,
            objective=objective,
            idempotency_key=idempotency_key,
            parent_run_id=parent_run_id,
            model_provider_id=model_provider_id,
        )
        if created:
            await self._execute(run, engine, raise_errors=True)
        return run, created

    async def enqueue(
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
        model_provider_id: str | None = None,
    ) -> tuple[AnalysisRun, bool]:
        """Create an auditable run and execute it in the application loop.

        The returned run is intentionally in ``created`` state.  Clients poll
        its status and replay append-only events, making Stage 1 / Stage 2
        progress visible while the chosen provider is still working.
        """
        run, created, engine = await self._prepare_run(
            workspace_id=workspace_id,
            thread_id=thread_id,
            mode=mode,
            snapshot_id=snapshot_id,
            snapshot_hash=snapshot_hash,
            objective=objective,
            idempotency_key=idempotency_key,
            parent_run_id=parent_run_id,
            model_provider_id=model_provider_id,
        )
        if created and os.getenv('XUNTRADE_STACK_PROFILE','').casefold()!='unified':
            task = asyncio.create_task(
                self._execute(run, engine, raise_errors=False),
                name=f"agent-analysis-{run.run_id}",
            )
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)
        return run, created

    async def _prepare_run(
        self,
        *,
        workspace_id: str,
        thread_id: str | None,
        mode: RunMode,
        snapshot_id: str,
        snapshot_hash: str,
        objective: str,
        idempotency_key: str,
        parent_run_id: str | None,
        model_provider_id: str | None,
    ) -> tuple[AnalysisRun, bool, TwoStageAnalysisEngine]:
        existing = await self._repository.find_by_idempotency(workspace_id, idempotency_key)
        if existing is not None:
            if (existing.mode != mode or existing.snapshot.snapshot_id != snapshot_id
                or existing.snapshot.snapshot_hash != snapshot_hash or existing.objective != objective.strip()
                or existing.thread_id != thread_id
                or (model_provider_id is not None and existing.model_provider_id != model_provider_id.casefold().strip())
                or (parent_run_id is not None and existing.parent_run_id != parent_run_id)):
                raise AgentRunStateConflictError('The Agent idempotency key is already bound to different inputs')
            # Idempotency replay must remain readable even if a previously
            # selected remote provider has since been disabled.
            return existing, False, self._deterministic_engine
        selected_provider_id, engine = self._select_engine(model_provider_id)
        snapshot = await self.snapshot(snapshot_id)
        if snapshot.snapshot_hash != snapshot_hash:
            raise AgentSnapshotHashMismatchError("Snapshot hash does not match the validated snapshot")
        if mode not in snapshot.profile.allowed_run_modes:
            raise AgentSourceCapabilityError(
                f"Source profile '{snapshot.profile.profile}' does not allow '{mode.value}' runs"
            )
        from platforms.data_hub.domain.data_use import DataUse
        await self._inputs.authorize(snapshot.profile.provider_id, snapshot.asset_class,
                                     DataUse.PAPER if mode is RunMode.PAPER else DataUse.OBSERVE)

        recent_runs = await self._repository.find_recent_completed(workspace_id, snapshot, limit=5)
        parent = await self._resolve_parent(workspace_id, parent_run_id, recent_runs)
        incremental = await self._incremental_context(snapshot, parent, recent_runs)
        await self._repository.save_snapshot(snapshot)
        await self._audit_store.save_snapshot(snapshot)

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
            parent_run_id=incremental.parent_run_id,
            model_provider_id=selected_provider_id,
        )
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            context={'incremental':asdict(incremental),'provider_fingerprint':self._provider_fingerprint(selected_provider_id)}
            await self._repository.create(run,execution_context=context)
        else:await self._repository.create(run)
        await self._record_artifact(
            run,
            "input",
            "snapshot_reference",
            {
                "snapshot_id": snapshot.snapshot_id,
                "snapshot_hash": snapshot.snapshot_hash,
                "closed_bar_count": len(snapshot.closed_bars),
                "profile": snapshot.profile.to_dict(),
            },
        )
        await self._record_artifact(run, "incremental", "context", incremental.to_dict())
        await self._emit(
            run,
            "plan_updated",
            {
                "objective": run.objective,
                "incremental": incremental.to_dict(),
                "engine_id": engine.engine_id,
                "model_provider_id": selected_provider_id,
            },
        )
        return run, True, engine

    async def _execute(
        self,
        run: AnalysisRun,
        engine: TwoStageAnalysisEngine,
        *,
        raise_errors: bool,
        frozen_context: dict | None = None,
    ) -> None:
        """Advance one created run through both stages and record every step."""
        snapshot = run.snapshot
        try:
            if frozen_context is not None:
                incremental=IncrementalAnalysisContext(**frozen_context)
            else:
                recent_runs = await self._repository.find_recent_completed(run.workspace_id, snapshot, limit=5)
                parent = await self._resolve_parent(run.workspace_id, run.parent_run_id, recent_runs)
                incremental = await self._incremental_context(snapshot, parent, recent_runs)
            await self._transition(run, RunState.QUEUED)
            await self._emit(
                run,
                "analysis_message",
                {
                    "stage": "system",
                    "kind": "status",
                    "content": "研究回合已创建；正在按已验证快照建立可审计分析上下文。",
                },
            )
            await self._transition(run, RunState.LOADING_SNAPSHOT)
            await self._emit(run, "tool_started", {"tool": "market.snapshot"})
            await self._emit(
                run,
                "tool_completed",
                {"tool": "market.snapshot", "snapshot": snapshot.to_dict()},
            )

            await self._transition(run, RunState.DIAGNOSING)
            await self._emit(
                run,
                "analysis_message",
                {
                    "stage": "stage1",
                    "kind": "model_request",
                    "content": (
                        f"阶段一已提交给 {run.model_provider_id}：仅分析 "
                        f"{len(snapshot.closed_bars)} 根已闭合 {snapshot.timeframe} K 线。"
                    ),
                },
            )
            await self._emit(run, "tool_started", {"tool": "price-action-decision.stage1"})
            stage1_stream = _StageStreamPublisher(self, run, "stage1")
            stage1 = await engine.diagnose(
                snapshot,
                run.objective,
                incremental,
                on_progress=stage1_stream,
            )
            await stage1_stream.flush()
            diagnosis_validation = validate_diagnosis(snapshot, stage1.payload)
            run.diagnosis = stage1.payload
            run.updated_at = datetime.now(timezone.utc)
            await self._repository.save(run)
            await self._record_artifact(run, "stage1", "engine_audit", stage1.audit)
            await self._record_artifact(run, "validation", "stage1", diagnosis_validation)
            await self._emit(run, "decision_updated", {"stage": "stage1", "diagnosis": run.diagnosis})
            await self._emit(
                run,
                "analysis_message",
                {
                    "stage": "stage1",
                    "kind": "validated_reasoning",
                    "content": self._diagnosis_stream_message(run.diagnosis),
                    "evidence": run.diagnosis.get("evidence", []),
                    "validation": diagnosis_validation,
                },
            )
            await self._emit(run, "tool_completed", {"tool": "price-action-decision.stage1"})

            route = self._strategy_router.route(snapshot, run.diagnosis)
            incremental = replace(
                incremental,
                strategy_context=route.strategy_ids,
                strategy_definitions=route.definitions,
            )
            await self._record_artifact(run, "stage2", "strategy_route", route.to_dict())
            await self._transition(run, RunState.DECIDING)
            await self._emit(
                run,
                "analysis_message",
                {
                    "stage": "stage2",
                    "kind": "model_request",
                    "content": (
                        f"阶段二已提交给 {run.model_provider_id}：将使用已校验的市场诊断"
                        f"与 {len(route.strategy_ids)} 条策略路由结果生成研究信号。"
                    ),
                },
            )
            await self._emit(run, "tool_started", {"tool": "price-action-decision.stage2"})
            stage2_stream = _StageStreamPublisher(self, run, "stage2")
            stage2 = await engine.decide(
                snapshot,
                run.objective,
                run.diagnosis,
                incremental,
                on_progress=stage2_stream,
            )
            await stage2_stream.flush()
            decision_validation = validate_decision(snapshot, run.diagnosis, stage2.payload)
            run.decision = {
                **stage2.payload,
                "strategy_ids": list(route.strategy_ids),
                "decision_trace_hash": self._decision_trace_hash(stage2.payload),
            }
            run.signal = self._signal_for_run(run, run.decision, engine)
            run.updated_at = datetime.now(timezone.utc)
            await self._repository.save(run)
            await self._record_artifact(run, "stage2", "engine_audit", stage2.audit)
            await self._record_artifact(run, "validation", "stage2", decision_validation)
            await self._emit(run, "decision_updated", {"stage": "stage2", "decision": run.decision})
            await self._emit(
                run,
                "analysis_message",
                {
                    "stage": "stage2",
                    "kind": "validated_reasoning",
                    "content": self._decision_stream_message(run.decision),
                    "decision_trace": run.decision.get("decision_trace", []),
                    "validation": decision_validation,
                },
            )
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
            audit = exc.details.get("engine_audit") if isinstance(exc, DataHubError) else None
            if isinstance(audit, dict):
                try:
                    await self._record_artifact(run, str(audit.get("stage", "unknown")), "engine_audit_failed", audit)
                except Exception:
                    # Preserve the original terminal failure and make an audit
                    # write failure visible without disclosing backend secrets.
                    run.error = {**error, "audit_error": "Engine failure audit could not be persisted"}
                    await self._repository.save(run)
            if raise_errors:
                raise

    def _provider_fingerprint(self,provider):
        if provider=='deterministic':return 'deterministic-v1'
        return self._model_provider_resolver.config_fingerprint(provider)

    async def execute_queued(self,grant):
        run=await self.get(grant['aggregate_id'])
        if run.state in self._terminal_states:return True
        run.snapshot=await self.snapshot(run.snapshot.snapshot_id)
        self._repository._dispatch_fences[run.run_id]=(str(grant['dispatch_id']),str(grant['lease_token']))
        try:
            if (run.model_provider_id!='deterministic' and (run.state is not RunState.CREATED or grant['delivery_count']>1)):
                run.state=RunState.FAILED
                run.error={'code':'MODEL_RESULT_UNKNOWN','message':'Interrupted model request requires reconciliation; no automatic paid retry'}
                await self._repository.save(run)
                await self._emit(run,'run_failed',run.error)
                return True
            if grant['payload']['context']['provider_fingerprint']!=self._provider_fingerprint(run.model_provider_id):
                run.state=RunState.FAILED
                run.error={'code':'MODEL_CONFIGURATION_CHANGED','message':'Frozen model configuration has changed'}
                await self._repository.save(run)
                return True
            _,engine=self._select_engine(run.model_provider_id)
            await self._execute(run,engine,raise_errors=False,frozen_context=grant['payload']['context']['incremental'])
            return run.state in self._terminal_states
        finally:self._repository._dispatch_fences.pop(run.run_id,None)

    @staticmethod
    def _diagnosis_stream_message(diagnosis: dict[str, Any]) -> str:
        """Build a readable, evidence-backed Stage 1 message for the live UI."""
        trend = diagnosis.get("trend") if isinstance(diagnosis.get("trend"), dict) else {}
        volatility = diagnosis.get("volatility") if isinstance(diagnosis.get("volatility"), dict) else {}
        levels = diagnosis.get("key_levels") if isinstance(diagnosis.get("key_levels"), dict) else {}
        return (
            "阶段一已通过语义校验。"
            f"趋势：{trend.get('label', trend.get('direction', '未提供'))}；"
            f"结构：{diagnosis.get('market_structure', '未提供')}；"
            f"波动：{volatility.get('label', '未提供')}；"
            f"支撑/阻力：{levels.get('support', '—')} / {levels.get('resistance', '—')}；"
            f"置信度：{diagnosis.get('confidence', '—')}/100。"
        )

    @staticmethod
    def _decision_stream_message(decision: dict[str, Any]) -> str:
        """Build a readable, evidence-backed Stage 2 message for the live UI."""
        targets = decision.get("take_profits")
        first_target = targets[0] if isinstance(targets, list) and targets else "未设置"
        return (
            "阶段二已通过信号语义校验。"
            f"倾向：{decision.get('stance', '未提供')}；"
            f"动作：{decision.get('trade_action', '未提供')}；"
            f"入场参考：{decision.get('entry_price', '—')}；"
            f"止损：{decision.get('stop_loss_price', 'null')}；"
            f"首个止盈：{first_target}；"
            f"置信度：{decision.get('confidence', '—')}/100。"
        )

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

    async def _resolve_parent(
        self,
        workspace_id: str,
        requested_parent_run_id: str | None,
        recent_runs: list[AnalysisRun],
    ) -> AnalysisRun | None:
        if requested_parent_run_id is None:
            return recent_runs[0] if recent_runs else None
        parent = await self._repository.get(requested_parent_run_id)
        if parent is None or parent.workspace_id != workspace_id:
            raise AgentRunNotFoundError(f"Parent run '{requested_parent_run_id}' does not exist in this workspace")
        if parent.state is not RunState.COMPLETED:
            raise AgentRunStateConflictError("An incremental parent run must be completed")
        return parent

    def _select_engine(self, requested_provider_id: str | None) -> tuple[str, TwoStageAnalysisEngine]:
        selected = (requested_provider_id or self._default_model_provider_id).casefold().strip()
        if not selected:
            selected = "deterministic"
        if selected == self._default_model_provider_id:
            return selected, self._engine
        if selected == "deterministic":
            return selected, self._deterministic_engine
        if self._model_provider_resolver is None:
            raise AgentModelProviderNotFoundError(f"Model provider '{selected}' is not registered")
        return selected, self._model_provider_resolver.resolve(selected)

    async def _incremental_context(
        self,
        snapshot: AnalysisSnapshot,
        parent: AnalysisRun | None,
        recent_runs: list[AnalysisRun],
    ) -> IncrementalAnalysisContext:
        parent_snapshot = await self._repository.get_snapshot(parent.snapshot.snapshot_id) if parent else None
        new_closed_bar_count = 0
        if parent_snapshot and parent_snapshot.closed_bars:
            anchor = parent_snapshot.closed_bars[-1].close_time
            new_closed_bar_count = sum(bar.close_time > anchor for bar in snapshot.closed_bars)
        elif parent and parent.snapshot.snapshot_hash != snapshot.snapshot_hash:
            # A legacy run without a durable bar artifact is still a useful audit
            # parent, but cannot prove an exact delta.
            new_closed_bar_count = len(snapshot.closed_bars)

        experiences = tuple(self._experience_entry(item) for item in recent_runs)
        return IncrementalAnalysisContext(
            parent_run_id=parent.run_id if parent else None,
            new_closed_bar_count=new_closed_bar_count,
            previous_diagnosis=parent.diagnosis if parent else None,
            previous_decision=parent.decision if parent else None,
            experience_entries=experiences,
        )

    @staticmethod
    def _experience_entry(run: AnalysisRun) -> dict[str, Any]:
        decision = run.decision or {}
        diagnosis = run.diagnosis or {}
        trend = diagnosis.get("trend") if isinstance(diagnosis.get("trend"), dict) else {}
        return {
            "run_id": run.run_id,
            "snapshot_hash": run.snapshot.snapshot_hash,
            "as_of": run.snapshot.as_of.isoformat(),
            "trend": trend.get("direction"),
            "trade_action": decision.get("trade_action"),
            "confidence": decision.get("confidence"),
        }

    async def _transition(self, run: AnalysisRun, state: RunState) -> None:
        run.state = state
        run.updated_at = datetime.now(timezone.utc)
        await self._repository.save(run)
        await self._emit(run, "phase_changed", {"state": state.value})

    async def _record_artifact(
        self,
        run: AnalysisRun,
        stage: str,
        artifact_kind: str,
        payload: dict[str, Any],
    ) -> None:
        await self._repository.append_artifact(run.run_id, stage, artifact_kind, payload)
        await self._audit_store.append_artifact(run.run_id, stage, artifact_kind, payload)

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

    def _signal_for_run(
        self,
        run: AnalysisRun,
        decision: dict[str, Any],
        engine: TwoStageAnalysisEngine,
    ) -> dict[str, Any]:
        if run.snapshot.profile.profile == "LIVE_OBSERVATION":
            status = "observation_only"
        elif run.mode is RunMode.PAPER:
            status = "paper_candidate"
        else:
            status = "research_only"
        signal_fields = (
            "trade_action",
            "side",
            "position_effect",
            "order_kind",
            "entry_price",
            "stop_loss_price",
            "protection_mode",
            "take_profits",
            "confidence",
            "decision_trace_hash",
            "expires_at",
        )
        signal = {field: decision.get(field) for field in signal_fields}
        signal["decision_trace_hash"] = signal["decision_trace_hash"] or self._decision_trace_hash(decision)
        signal["expires_at"] = signal["expires_at"] or (
            run.snapshot.as_of + self._expiry(run.snapshot.timeframe)
        ).isoformat()
        return {
            "signal_id": new_uuid7(),
            "run_id": run.run_id,
            "snapshot_id": run.snapshot.snapshot_id,
            "snapshot_hash": run.snapshot.snapshot_hash,
            "source_profile": run.snapshot.profile.profile,
            "replayability": run.snapshot.profile.replayability.value,
            "instrument_id": run.snapshot.instrument_id,
            "instrument_spec_version": "unresolved-mvp",
            "decision_policy_version": engine.engine_id,
            "strategy_version": (decision.get("strategy_ids") or [None])[0],
            "risk_budget": {"amount": "2000.00", "currency": "CNY"},
            "status": status,
            **signal,
        }

    @staticmethod
    def _decision_trace_hash(decision: dict[str, Any]) -> str:
        value = decision.get("decision_trace_hash")
        if isinstance(value, str) and value:
            return value
        trace = decision.get("decision_trace", [])
        encoded = json.dumps(trace, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    @staticmethod
    def _expiry(timeframe: str) -> timedelta:
        return {
            "1m": timedelta(minutes=5),
            "5m": timedelta(minutes=20),
            "15m": timedelta(hours=1),
            "30m": timedelta(hours=2),
            "1h": timedelta(hours=4),
            "4h": timedelta(hours=12),
            "1d": timedelta(days=2),
            "1month": timedelta(days=35),
        }.get(timeframe, timedelta(days=1))

    @staticmethod
    def _error_payload(error: Exception) -> dict[str, str]:
        if isinstance(error, DataHubError):
            payload = {"code": error.code, "message": str(error)}
            detail = error.details.get("last_error")
            if isinstance(detail, str) and detail:
                payload["detail"] = detail
            elif isinstance(error.details.get("errors"), list):
                payload["detail"] = "; ".join(str(item) for item in error.details["errors"])[:1000]
            return payload
        return {"code": "INTERNAL_ERROR", "message": "Agent analysis did not complete"}
