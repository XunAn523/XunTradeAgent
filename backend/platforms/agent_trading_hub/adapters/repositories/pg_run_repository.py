from __future__ import annotations

import asyncio
import json
from datetime import datetime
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
from platforms.shared.kernel.ids import new_uuid7


class PostgresAgentRunRepository:
    """PostgreSQL authority for Agent metadata, results, and SSE replay events.

    Snapshot JSON deliberately excludes CanonicalMarketBar arrays.  Live market data
    remains a data-hub cache concern, while this repository preserves provenance.
    """

    def __init__(self, database_url: str) -> None:
        self._database_url = database_url
        self._pool: Any | None = None
        self._pool_guard = asyncio.Lock()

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

    async def create(self, run: AnalysisRun) -> None:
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
                    insert into analysis_runs (
                        run_id, workspace_id, thread_id, mode, state, objective,
                        idempotency_key, correlation_id, parent_run_id,
                        source_profile, replayability, snapshot, diagnosis, decision,
                        signal, error, created_at, updated_at
                    ) values (
                        $1, $2, $3, $4, $5, $6,
                        $7, $8, $9,
                        $10, $11, $12::jsonb, null, null,
                        null, null, $13, $14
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
                    run.snapshot.profile.profile,
                    run.snapshot.profile.replayability.value,
                    json.dumps(run.snapshot.to_dict()),
                    run.created_at,
                    run.updated_at,
                )

    async def save(self, run: AnalysisRun) -> None:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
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
        await pool.execute(
            """
            insert into agent_messages (message_id, run_id, role, content)
            values ($1, $2, $3, $4)
            """,
            new_uuid7(),
            run_id,
            role,
            content,
        )

    async def close(self) -> None:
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
        snapshot = AnalysisSnapshot(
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
            closed_bars=(),
            forming_bar=None,
            fixture_version=snapshot_payload.get("fixture_version"),
            artifact_sha256=snapshot_payload.get("artifact_sha256"),
        )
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
