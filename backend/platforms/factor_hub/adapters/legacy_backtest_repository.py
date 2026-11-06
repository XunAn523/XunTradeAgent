"""Atomic database records for historical zero-cost backtests."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
import hashlib
import json
from typing import Any

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID, PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.ports.artifact_store import StoredArtifact


class LegacyBacktestRepository:
    def __init__(self, get_pool: Callable[[], Awaitable[Any]], outbox: PostgresOutboxRepository) -> None:
        self._get_pool = get_pool
        self._outbox = outbox

    async def persist(self, result: dict[str, Any], report: StoredArtifact, resource_revision: int) -> None:
        backtest_run_id, mode, resource_id = result['run_id'], result['mode'], result['resource_id']
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await self._ensure_backtest_profile(connection)
                await connection.execute(
                    """
                    insert into backtest.backtest_runs (
                        backtest_run_id, tenant_id, idempotency_key, resource_type, resource_id, resource_revision,
                        dataset_snapshot_id, backtest_profile_id, backtest_profile_revision, engine_id, state,
                        summary_metrics, started_at, finished_at
                    ) values ($1::uuid, $2::uuid, $3, $4, $5::uuid, $6, $7::uuid, $8::uuid, 1,
                              'deterministic_ohlc_v2', 'SUCCEEDED', $9::jsonb, now(), now())
                    """,
                    backtest_run_id,
                    LOCAL_TENANT_ID,
                    backtest_run_id,
                    "STRATEGY" if mode == "strategy" else "FACTOR",
                    resource_id,
                    resource_revision,
                    result["snapshot_id"],
                    profile_id,
                    json.dumps(result["metrics"]),
                )
                await connection.execute(
                    """
                    insert into backtest.backtest_run_events (backtest_run_id, sequence, event_id, event_type, payload)
                    values ($1::uuid, 1, $2::uuid, 'backtest.completed', $3::jsonb)
                    """,
                    backtest_run_id,
                    new_uuid7(),
                    json.dumps({"summary_metrics": result["metrics"]}),
                )
                await connection.execute(
                    """
                    insert into backtest.backtest_reports (
                        report_id, backtest_run_id, summary_metrics, report_artifact_id, content_sha256
                    ) values ($1::uuid, $2::uuid, $3::jsonb, $4::uuid, $5)
                    """,
                    new_uuid7(),
                    backtest_run_id,
                    json.dumps(result["metrics"]),
                    report.artifact_id,
                    report.sha256,
                )
                event = EventEnvelope.create(
                    "backtest.run.completed.v1",
                    {"backtest_run_id": backtest_run_id},
                    dedup_key=backtest_run_id,
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="backtest_run", aggregate_id=backtest_run_id, connection=connection
                )

    async def _ensure_backtest_profile(self, connection: Any) -> str:
        profile_id = "00000000-0000-0000-0000-000000000022"
        await connection.execute(
            """
            insert into backtest.backtest_profiles (
                backtest_profile_id, revision, tenant_id, fill_policy, fee_model, slippage_model,
                calendar_policy, profile_hash
            ) values ($1::uuid, 1, $2::uuid, $3::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, $4)
            on conflict do nothing
            """,
            profile_id, LOCAL_TENANT_ID,
            json.dumps({"id": "next_open_target_exposure_v1", "signal_timing": "next_open"}),
            hashlib.sha256(b"next_open_target_exposure_v1").hexdigest(),
        )
        return profile_id


