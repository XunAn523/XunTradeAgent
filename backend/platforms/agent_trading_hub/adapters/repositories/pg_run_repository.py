from __future__ import annotations

import asyncio
import hashlib
import json
import os
from datetime import datetime
from decimal import Decimal
from typing import Any

from platforms.agent_trading_hub.domain.models import (
    AnalysisMode,
    AnalysisRun,
    AnalysisSnapshot,
    AnalysisSourceProfile,
    Replayability,
    RunEvent,
    RunMode,
    RunState,
)
from platforms.data_hub.domain.canonical_market_bar import BarSource, CanonicalMarketBar
from platforms.data_hub.domain.quality import QualityStatus
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.kernel.errors import AgentSnapshotHashMismatchError
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.ports.artifact_store import ArtifactStore


class PostgresAgentRunRepository:
    """PostgreSQL authority for Agent runs, input evidence, and audit artifacts."""

    def __init__(self, database_url: str, artifact_store: ArtifactStore | None = None) -> None:
        self._database_url = database_url
        self._artifact_store = artifact_store
        self._artifacts = PostgresArtifactRepository(database_url) if artifact_store is not None else None
        self._pool: Any | None = None
        self._pool_guard = asyncio.Lock()
        self._dispatch_fences={}

    async def find_by_idempotency(self, workspace_id: str, idempotency_key: str) -> AnalysisRun | None:
        pool = await self._get_pool()
        record = await pool.fetchrow(
            """
            select * from analysis_runs
             where workspace_id = $1 and idempotency_key = $2
            """,
            workspace_id,
            idempotency_key,
        )
        return self._run_from_record(record) if record is not None else None

    async def get(self, run_id: str) -> AnalysisRun | None:
        pool = await self._get_pool()
        record = await pool.fetchrow("select * from analysis_runs where run_id = $1", run_id)
        return self._run_from_record(record) if record is not None else None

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
        pool = await self._get_pool()
        records = await pool.fetch(
            """
            select * from analysis_runs
             where workspace_id = $1
               and state = 'completed'
               and snapshot ->> 'instrument_id' = $2
               and snapshot ->> 'timeframe' = $3
               and snapshot ->> 'provider_id' = $4
             order by created_at desc
             limit $5
            """,
            workspace_id,
            snapshot.instrument_id,
            snapshot.timeframe,
            snapshot.profile.provider_id,
            max(1, limit),
        )
        return [self._run_from_record(record) for record in records]

    async def save_snapshot(self, snapshot: AnalysisSnapshot) -> None:
        pool = await self._get_pool()
        metadata = {
            **snapshot.to_dict(),
            "forming_bar": snapshot.forming_bar.to_dict() if snapshot.forming_bar is not None else None,
        }
        bars = [bar.to_dict() for bar in snapshot.closed_bars]
        content = json.dumps(
            {"metadata": metadata, "bars": bars},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        content_sha256 = hashlib.sha256(content.encode("utf-8")).hexdigest()
        if self._artifact_store is not None and self._artifacts is not None:
            artifact = await self._artifact_store.put_immutable(
                content.encode("utf-8"),
                tenant_id=LOCAL_TENANT_ID,
                artifact_id=new_uuid7(),
                kind="agent.input_snapshot",
                content_type="application/json",
                retention_class="research-audit",
            )
            artifact = await self._artifacts.register(
                artifact,
                metadata={"snapshot_id": snapshot.snapshot_id, "snapshot_hash": snapshot.snapshot_hash},
            )
            async with pool.acquire() as connection:
                async with connection.transaction():
                    await connection.execute(
                        """
                        insert into agent.input_snapshot_artifacts (
                            snapshot_id, tenant_id, artifact_id, snapshot_hash, content_sha256
                        ) values ($1, $2::uuid, $3::uuid, $4, $5)
                        on conflict (snapshot_id) do nothing
                        """,
                        snapshot.snapshot_id, LOCAL_TENANT_ID, artifact.artifact_id,
                        snapshot.snapshot_hash, content_sha256,
                    )
                    await connection.execute(
                        """
                        insert into core.artifact_links (tenant_id, aggregate_type, aggregate_id, role, artifact_id)
                        values ($1::uuid, 'agent_snapshot', $2, 'input', $3::uuid)
                        on conflict (tenant_id, aggregate_type, aggregate_id, role) do update
                            set artifact_id = excluded.artifact_id, created_at = now()
                        """,
                        LOCAL_TENANT_ID, snapshot.snapshot_id, artifact.artifact_id,
                    )
                    if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
                        from platforms.shared.adapters.analytics import AnalyticsStore
                        await AnalyticsStore.enqueue_ref(connection,'agent-input',artifact.artifact_id,{'artifact_id':artifact.artifact_id,'sha256':artifact.sha256})
            if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':return
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            raise ValueError('Unified Agent snapshots require a verified immutable artifact')
        await pool.execute(
            """
            insert into agent_snapshot_artifacts (
                snapshot_id, snapshot_hash, provider_id, source_profile, replayability,
                metadata, bars, content_sha256
            ) values ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8)
            on conflict (snapshot_id) do nothing
            """,
            snapshot.snapshot_id,
            snapshot.snapshot_hash,
            snapshot.profile.provider_id,
            snapshot.profile.profile,
            snapshot.profile.replayability.value,
            json.dumps(metadata),
            json.dumps(bars),
            content_sha256,
        )

    async def get_snapshot(self, snapshot_id: str) -> AnalysisSnapshot | None:
        pool = await self._get_pool()
        if self._artifact_store is not None and self._artifacts is not None:
            object_record = await pool.fetchrow(
                """
                select artifact_id, snapshot_hash, content_sha256
                  from agent.input_snapshot_artifacts where snapshot_id = $1
                """,
                snapshot_id,
            )
            if object_record is not None:
                artifact = await self._artifacts.find(str(object_record["artifact_id"]))
                if artifact is None:
                    raise AgentSnapshotHashMismatchError("Agent snapshot artifact metadata is unavailable")
                content = (await self._artifact_store.open_verified(artifact)).decode("utf-8")
                if hashlib.sha256(content.encode("utf-8")).hexdigest() != object_record["content_sha256"]:
                    raise AgentSnapshotHashMismatchError("Agent snapshot object content hash does not match")
                document = json.loads(content)
                snapshot = self._snapshot_from_payload(document["metadata"], document["bars"])
                canonical_bars = json.dumps(
                    [bar.to_dict() for bar in snapshot.closed_bars],
                    ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                )
                if hashlib.sha256(canonical_bars.encode("utf-8")).hexdigest() != object_record["snapshot_hash"]:
                    raise AgentSnapshotHashMismatchError("Agent snapshot bar hash does not match")
                return snapshot
        record = await pool.fetchrow(
            "select metadata, bars, content_sha256 from agent_snapshot_artifacts where snapshot_id = $1",
            snapshot_id,
        )
        if record is None:
            return None
        metadata = self._decode_json(record["metadata"]) or {}
        bars = self._decode_json_value(record["bars"])
        content = json.dumps(
            {"metadata": metadata, "bars": bars},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        if hashlib.sha256(content.encode("utf-8")).hexdigest() != record["content_sha256"]:
            raise AgentSnapshotHashMismatchError("Persisted snapshot artifact content hash does not match")
        snapshot = self._snapshot_from_payload(metadata, bars)
        canonical_bars = json.dumps(
            [bar.to_dict() for bar in snapshot.closed_bars],
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        if hashlib.sha256(canonical_bars.encode("utf-8")).hexdigest() != snapshot.snapshot_hash:
            raise AgentSnapshotHashMismatchError("Persisted snapshot bar hash does not match")
        return snapshot

    async def create(self, run: AnalysisRun, *, execution_context=None) -> None:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute(
                    """
                    insert into workspaces (workspace_id, tenant_id, paper_submit_policy)
                    values ($1, 'default', 'require_human_approval')
                    on conflict (workspace_id) do nothing
                    """,
                    run.workspace_id,
                )
                if run.thread_id is not None:
                    await connection.execute(
                        """
                        insert into threads (thread_id, workspace_id)
                        values ($1, $2)
                        on conflict (thread_id) do nothing
                        """,
                        run.thread_id,
                        run.workspace_id,
                    )
                await connection.execute(
                    """
                    insert into core.workspaces (
                        workspace_id, tenant_id, owner_principal_id, name, paper_submit_policy
                    ) values ($1, '00000000-0000-0000-0000-000000000001',
                              '00000000-0000-0000-0000-000000000002', $1, 'require_human_approval')
                    on conflict (workspace_id) do nothing
                    """,
                    run.workspace_id,
                )
                if run.thread_id is not None:
                    await connection.execute(
                        """
                        insert into agent.threads (thread_id, workspace_id, tenant_id)
                        values ($1, $2, '00000000-0000-0000-0000-000000000001')
                        on conflict (thread_id) do nothing
                        """,
                        run.thread_id,
                        run.workspace_id,
                    )
                await connection.execute(
                    """
                    insert into agent.model_provider_configs (
                        model_provider_id, display_name, provider_kind, capabilities
                    ) values ($1, $1, 'configured', '{}'::jsonb)
                    on conflict (model_provider_id) do nothing
                    """,
                    run.model_provider_id,
                )
                await connection.execute(
                    """
                    insert into analysis_runs (
                        run_id, workspace_id, thread_id, mode, state, objective,
                        idempotency_key, correlation_id, parent_run_id,
                        model_provider_id,
                        source_profile, replayability, snapshot, diagnosis, decision,
                        signal, error, created_at, updated_at
                    ) values (
                        $1, $2, $3, $4, $5, $6,
                        $7, $8, $9,
                        $10,
                        $11, $12, $13::jsonb, null, null,
                        null, null, $14, $15
                    )
                    """,
                    run.run_id,
                    run.workspace_id,
                    run.thread_id,
                    run.mode.value,
                    run.state.value,
                    run.objective,
                    run.idempotency_key,
                    run.correlation_id,
                    run.parent_run_id,
                    run.model_provider_id,
                    run.snapshot.profile.profile,
                    run.snapshot.profile.replayability.value,
                    json.dumps(run.snapshot.to_dict()),
                    run.created_at,
                    run.updated_at,
                )
                await connection.execute(
                    """
                    insert into agent.analysis_runs (
                        run_id, tenant_id, workspace_id, thread_id, mode, state, objective,
                        idempotency_key, correlation_id, parent_run_id, model_provider_id,
                        source_profile, replayability, diagnosis, decision, signal, error, created_at, updated_at
                    ) values (
                        $1, '00000000-0000-0000-0000-000000000001', $2, $3, $4, $5, $6,
                        $7, $8, $9, $10, $11, $12, null, null, null, null, $13, $14
                    ) on conflict (run_id) do nothing
                    """,
                    run.run_id,
                    run.workspace_id,
                    run.thread_id,
                    run.mode.value,
                    run.state.value,
                    run.objective,
                    run.idempotency_key,
                    run.correlation_id,
                    run.parent_run_id,
                    run.model_provider_id,
                    run.snapshot.profile.profile,
                    run.snapshot.profile.replayability.value,
                    run.created_at,
                    run.updated_at,
                )

                if execution_context is not None:
                    from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
                    await DispatchRepository.enqueue_in(connection,'agent',run.run_id,run.run_id,{'context':execution_context})

    async def save(self, run: AnalysisRun) -> None:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                if run.run_id in self._dispatch_fences:
                    from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
                    await DispatchRepository.fence(connection,*self._dispatch_fences[run.run_id])
                await connection.execute(
                    """
                    update analysis_runs
                       set state = $2, updated_at = $3, diagnosis = $4::jsonb,
                           decision = $5::jsonb, signal = $6::jsonb, error = $7::jsonb
                     where run_id = $1
                    """,
                    run.run_id,
                    run.state.value,
                    run.updated_at,
                    self._json_or_none(run.diagnosis),
                    self._json_or_none(run.decision),
                    self._json_or_none(run.signal),
                    self._json_or_none(run.error),
                )
                await connection.execute(
                    """
                    update agent.analysis_runs
                       set state = $2, updated_at = $3, diagnosis = $4::jsonb,
                           decision = $5::jsonb, signal = $6::jsonb, error = $7::jsonb
                     where run_id = $1
                    """,
                    run.run_id,
                    run.state.value,
                    run.updated_at,
                    self._json_or_none(run.diagnosis),
                    self._json_or_none(run.decision),
                    self._json_or_none(run.signal),
                    self._json_or_none(run.error),
                )
                if run.diagnosis is not None:
                    await connection.execute(
                        """
                        insert into decision_records (run_id, stage, payload, decision_trace_hash)
                        values ($1, 'stage1', $2::jsonb, null)
                        on conflict (run_id, stage) do update set payload = excluded.payload
                        """,
                        run.run_id,
                        json.dumps(run.diagnosis),
                    )
                    await connection.execute(
                        """
                        insert into agent.decision_records (run_id, stage, payload)
                        values ($1, 'stage1', $2::jsonb)
                        on conflict (run_id, stage) do update set payload = excluded.payload, updated_at = now()
                        """,
                        run.run_id,
                        json.dumps(run.diagnosis),
                    )
                if run.decision is not None:
                    await connection.execute(
                        """
                        insert into decision_records (run_id, stage, payload, decision_trace_hash)
                        values ($1, 'stage2', $2::jsonb, $3)
                        on conflict (run_id, stage) do update
                            set payload = excluded.payload, decision_trace_hash = excluded.decision_trace_hash
                        """,
                        run.run_id,
                        json.dumps(run.decision),
                        run.decision.get("decision_trace_hash"),
                    )
                    await connection.execute(
                        """
                        insert into agent.decision_records (run_id, stage, payload, visible_trace_hash)
                        values ($1, 'stage2', $2::jsonb, $3)
                        on conflict (run_id, stage) do update
                            set payload = excluded.payload, visible_trace_hash = excluded.visible_trace_hash, updated_at = now()
                        """,
                        run.run_id,
                        json.dumps(run.decision),
                        run.decision.get("decision_trace_hash"),
                    )
                if run.signal is not None:
                    await connection.execute(
                        """
                        insert into trade_signals (
                            signal_id, run_id, instrument_id, status, protection_mode,
                            stop_loss_price, payload, created_at
                        ) values ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)
                        on conflict (signal_id) do nothing
                        """,
                        run.signal["signal_id"],
                        run.run_id,
                        run.signal["instrument_id"],
                        run.signal["status"],
                        run.signal["protection_mode"],
                        run.signal.get("stop_loss_price"),
                        json.dumps(run.signal),
                        run.updated_at,
                    )
                    await connection.execute(
                        """
                        insert into agent.trade_signal_drafts (
                            signal_id, run_id, instrument_id, status, protection_mode,
                            stop_loss_price, take_profit_price, payload, created_at
                        ) values ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9)
                        on conflict (signal_id) do update set payload = excluded.payload,
                            stop_loss_price = excluded.stop_loss_price, take_profit_price = excluded.take_profit_price
                        """,
                        run.signal["signal_id"],
                        run.run_id,
                        run.signal["instrument_id"],
                        run.signal["status"],
                        run.signal["protection_mode"],
                        run.signal.get("stop_loss_price"),
                        run.signal.get("take_profit_price"),
                        json.dumps(run.signal),
                        run.updated_at,
                    )

    async def append_event(self, event: RunEvent) -> None:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute("select pg_advisory_xact_lock(hashtext($1))", event.run_id)
                sequence = await connection.fetchval(
                    "select coalesce(max(sequence), 0) + 1 from agent_run_events where run_id = $1",
                    event.run_id,
                )
                await connection.execute(
                    """
                    insert into agent_run_events (
                        event_id, run_id, sequence, timestamp, event_type, correlation_id, payload
                    ) values ($1, $2, $3, $4, $5, $6, $7::jsonb)
                    on conflict (event_id) do nothing
                    """,
                    event.event_id,
                    event.run_id,
                    sequence,
                    event.timestamp,
                    event.event_type,
                    event.correlation_id,
                    json.dumps(event.payload),
                )
                await connection.execute(
                    """
                    insert into agent.analysis_run_events (
                        run_id, sequence, event_id, event_type, correlation_id, payload, occurred_at
                    ) values ($1, $2, $3, $4, $5, $6::jsonb, $7)
                    on conflict (run_id, sequence) do nothing
                    """,
                    event.run_id,
                    sequence,
                    event.event_id,
                    event.event_type,
                    event.correlation_id,
                    json.dumps(event.payload),
                    event.timestamp,
                )

    async def list_events(self, run_id: str, after_event_id: str | None = None) -> list[RunEvent]:
        pool = await self._get_pool()
        after_sequence = 0
        if after_event_id:
            after_sequence = await pool.fetchval(
                "select sequence from agent_run_events where run_id = $1 and event_id = $2",
                run_id,
                after_event_id,
            ) or 0
        records = await pool.fetch(
            """
            select event_id, run_id, sequence, timestamp, event_type, correlation_id, payload
              from agent_run_events
             where run_id = $1 and sequence > $2
             order by sequence
            """,
            run_id,
            after_sequence,
        )
        return [self._event_from_record(record) for record in records]

    async def append_message(self, run_id: str, role: str, content: str) -> None:
        pool = await self._get_pool()
        message_id = new_uuid7()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute(
                    """
                    insert into agent_messages (message_id, run_id, role, content)
                    values ($1, $2, $3, $4)
                    """,
                    message_id,
                    run_id,
                    role,
                    content,
                )
                await connection.execute(
                    """
                    insert into agent.messages (message_id, run_id, role, content)
                    values ($1, $2, $3, $4)
                    on conflict (message_id) do nothing
                    """,
                    message_id,
                    run_id,
                    role,
                    content,
                )

    async def append_artifact(
        self,
        run_id: str,
        stage: str,
        artifact_kind: str,
        payload: dict[str, Any],
    ) -> None:
        pool = await self._get_pool()
        artifact_id = new_uuid7()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute(
                    """
                    insert into agent_run_artifacts (artifact_id, run_id, stage, artifact_kind, payload)
                    values ($1, $2, $3, $4, $5::jsonb)
                    """,
                    artifact_id,
                    run_id,
                    stage,
                    artifact_kind,
                    json.dumps(payload),
                )
                await connection.execute(
                    """
                    insert into agent.run_artifact_references (
                        run_id, stage, artifact_kind, legacy_payload
                    ) values ($1, $2, $3, $4::jsonb)
                    """,
                    run_id,
                    stage,
                    artifact_kind,
                    json.dumps(payload),
                )

    async def close(self) -> None:
        if self._artifacts is not None:
            await self._artifacts.close()
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._pool_guard:
            if self._pool is None:
                import asyncpg

                self._pool = await asyncpg.create_pool(
                    self._database_url,
                    min_size=1,
                    max_size=3,
                    command_timeout=5,
                )
        return self._pool

    @staticmethod
    def _json_or_none(value: dict[str, Any] | None) -> str | None:
        return json.dumps(value) if value is not None else None

    @classmethod
    def _run_from_record(cls, record: Any) -> AnalysisRun:
        snapshot_payload = cls._decode_json(record["snapshot"])
        snapshot = cls._snapshot_from_payload(snapshot_payload, [])
        return AnalysisRun(
            run_id=str(record["run_id"]),
            workspace_id=record["workspace_id"],
            thread_id=record["thread_id"],
            mode=RunMode(record["mode"]),
            objective=record["objective"],
            idempotency_key=record["idempotency_key"],
            correlation_id=record["correlation_id"],
            snapshot=snapshot,
            state=RunState(record["state"]),
            created_at=record["created_at"],
            updated_at=record["updated_at"],
            parent_run_id=record["parent_run_id"],
            model_provider_id=record["model_provider_id"],
            diagnosis=cls._decode_json(record["diagnosis"]),
            decision=cls._decode_json(record["decision"]),
            signal=cls._decode_json(record["signal"]),
            error=cls._decode_json(record["error"]),
        )

    @classmethod
    def _event_from_record(cls, record: Any) -> RunEvent:
        return RunEvent(
            event_id=str(record["event_id"]),
            run_id=str(record["run_id"]),
            sequence=record["sequence"],
            timestamp=record["timestamp"],
            event_type=record["event_type"],
            correlation_id=record["correlation_id"],
            payload=cls._decode_json(record["payload"]) or {},
        )

    @staticmethod
    def _decode_json(value: Any) -> dict[str, Any] | None:
        if value is None:
            return None
        if isinstance(value, dict):
            return value
        return json.loads(value)

    @staticmethod
    def _decode_json_value(value: Any) -> Any:
        if isinstance(value, (dict, list)):
            return value
        return json.loads(value)

    @classmethod
    def _snapshot_from_payload(
        cls,
        snapshot_payload: dict[str, Any],
        bars_payload: Any,
    ) -> AnalysisSnapshot:
        profile = AnalysisSourceProfile(
            provider_id=snapshot_payload["provider_id"],
            profile=snapshot_payload["source_profile"],
            analysis_mode=AnalysisMode(snapshot_payload["analysis_mode"]),
            replayability=Replayability(snapshot_payload["replayability"]),
            allowed_run_modes=frozenset(RunMode(item) for item in snapshot_payload["allowed_run_modes"]),
            allow_forming_context=bool(snapshot_payload["allow_forming_context"]),
            allow_factor_signal=bool(snapshot_payload["allow_factor_signal"]),
            allow_order_intent=bool(snapshot_payload["allow_order_intent"]),
        )
        closed_bars = tuple(cls._bar_from_payload(item) for item in bars_payload)
        forming_payload = snapshot_payload.get("forming_bar")
        return AnalysisSnapshot(
            snapshot_id=snapshot_payload["snapshot_id"],
            snapshot_hash=snapshot_payload["snapshot_hash"],
            input_hash=snapshot_payload["input_hash"],
            profile=profile,
            instrument_id=snapshot_payload["instrument_id"],
            asset_class=snapshot_payload["asset_class"],
            venue_id=snapshot_payload["venue_id"],
            timeframe=snapshot_payload["timeframe"],
            as_of=datetime.fromisoformat(snapshot_payload["as_of"]),
            observed_at=datetime.fromisoformat(snapshot_payload["observed_at"]),
            cache_state=snapshot_payload["cache_state"],
            quality_status=snapshot_payload["quality_status"],
            symbol_mapping_version=snapshot_payload["symbol_mapping_version"],
            transformer_version=snapshot_payload["transformer_version"],
            closed_bars=closed_bars,
            forming_bar=cls._bar_from_payload(forming_payload) if forming_payload else None,
            fixture_version=snapshot_payload.get("fixture_version"),
            artifact_sha256=snapshot_payload.get("artifact_sha256"),
        )

    @staticmethod
    def _bar_from_payload(payload: dict[str, Any]) -> CanonicalMarketBar:
        source = payload["source"]
        derived = payload.get("derived_from_timeframe")
        return CanonicalMarketBar(
            instrument_id=payload["instrument_id"],
            timeframe=CanonicalTimeframe(payload["timeframe"]),
            open_time=datetime.fromisoformat(payload["open_time"]),
            close_time=datetime.fromisoformat(payload["close_time"]),
            open=Decimal(payload["open"]),
            high=Decimal(payload["high"]),
            low=Decimal(payload["low"]),
            close=Decimal(payload["close"]),
            volume=Decimal(payload["volume"]) if payload.get("volume") is not None else None,
            turnover=Decimal(payload["turnover"]) if payload.get("turnover") is not None else None,
            price_currency=payload["price_currency"],
            price_basis=payload["price_basis"],
            volume_unit=payload["volume_unit"],
            is_closed=bool(payload["is_closed"]),
            source=BarSource(
                provider_id=source["provider_id"],
                provider_schema_version=source["provider_schema_version"],
                mapping_version=source["mapping_version"],
                transformer_version=source["transformer_version"],
            ),
            revision=int(payload.get("revision", 1)),
            quality_status=QualityStatus(payload["quality_status"]),
            derived_from_timeframe=CanonicalTimeframe(derived) if derived else None,
        )
