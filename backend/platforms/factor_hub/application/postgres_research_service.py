"""Durable MVP factor, strategy, and backtest façade.

The deterministic formula engine remains intentionally small, but its inputs and
outputs are persisted as a dataset snapshot plus immutable artifacts.  PostgreSQL
is the lifecycle authority; no user-visible run is reconstructed from an
in-process dictionary after it has been committed.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import uuid
from datetime import datetime, timezone
from typing import Any

from platforms.data_hub.application.market_data_collector import MarketDataCollector
from platforms.data_hub.application.query_bars import MarketQueryService
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService, SnapshotRequest
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.application.mvp_research_service import (
    MvpResearchService,
    ResearchDataPendingError,
    ResearchEngineUnavailableError,
    replay_ohlc_backtest,
)
from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID, PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.ports.artifact_store import ArtifactStore, StoredArtifact


_LOCAL_PRINCIPAL_ID = "00000000-0000-0000-0000-000000000002"
_SEARCH_PROFILE_ID = "00000000-0000-0000-0000-000000000020"


class PostgresResearchService:
    """Persistent implementation of the existing research API surface."""

    def __init__(
        self,
        query_bars: MarketQueryService,
        collector: MarketDataCollector,
        *,
        database_url: str,
        artifact_store: ArtifactStore,
        snapshots: DatasetSnapshotService,
    ) -> None:
        self._engine = MvpResearchService(query_bars, collector)
        self._database_url = database_url
        self._artifact_store = artifact_store
        self._snapshots = snapshots
        self._artifacts = PostgresArtifactRepository(database_url)
        self._outbox = PostgresOutboxRepository(database_url)
        self._pool: Any | None = None
        self._guard = asyncio.Lock()

    async def create_factor_run(
        self,
        provider_id: str,
        instrument_id: str,
        timeframe: CanonicalTimeframe,
        bar_limit: int,
        engine_id: str = "deterministic_baseline_v1",
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        key = idempotency_key or new_uuid7()
        existing = await self._existing_factor_run(key)
        if existing is not None:
            return existing
        snapshot = await self._snapshots.create(
            SnapshotRequest(
                provider_id=provider_id,
                instrument_id=instrument_id,
                timeframe=timeframe,
                min_bars=max(40, min(bar_limit, 500)),
                max_bars=min(max(bar_limit, 40), 500),
            ),
            idempotency_key=f"factor-input:{key}",
        )
        bars = await self._read_parquet_rows(snapshot["parquet_artifact_id"])
        result = MvpResearchService.deterministic_run_from_snapshot(
            provider_id=provider_id,
            instrument_id=instrument_id,
            timeframe=timeframe,
            snapshot_id=snapshot["snapshot_id"],
            snapshot_hash=snapshot["snapshot_hash"],
            created_at=snapshot["created_at"],
            bars=bars,
            engine_id=engine_id,
        )
        return await self._persist_factor_run(result, idempotency_key=key)

    async def list_runs(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            """
            select run.factor_run_id
              from factor.factor_runs run
             where run.tenant_id = $1::uuid
             order by run.created_at desc
            """,
            LOCAL_TENANT_ID,
        )
        return [value for row in rows if (value := await self.get_run(str(row["factor_run_id"]))) is not None]

    async def get_run(self, run_id: str) -> dict[str, Any] | None:
        return await self._read_json_artifact("factor_run", run_id, "result")

    async def list_factors(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            """
            select definition.factor_id, revision.revision, revision.state
              from factor.factor_definitions definition
              join factor.factor_revisions revision on revision.factor_id = definition.factor_id
             where definition.tenant_id = $1::uuid
             order by definition.created_at desc
            """,
            LOCAL_TENANT_ID,
        )
        values: list[dict[str, Any]] = []
        for row in rows:
            factor = await self._read_json_artifact("factor", str(row["factor_id"]), "result")
            if factor is not None:
                factor["revision"] = row["revision"]
                factor["state"] = row["state"]
                values.append(factor)
        return values

    async def publish_factor(self, factor_id: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                result = await connection.execute(
                    """
                    update factor.factor_revisions
                       set state = 'PUBLISHED', published_at = now()
                     where factor_id = $1::uuid and revision = 1 and state in ('VALIDATED', 'PUBLISHED')
                    """,
                    factor_id,
                )
                if result == "UPDATE 0":
                    return None
                await connection.execute(
                    """
                    insert into factor.factor_publications (
                        publication_id, factor_id, factor_revision, channel, state, approved_by, approved_at
                    ) values ($1::uuid, $2::uuid, 1, 'RESEARCH', 'PUBLISHED', $3::uuid, now())
                    on conflict (factor_id, factor_revision, channel) do update
                        set state = 'PUBLISHED', approved_at = now()
                    """,
                    new_uuid7(),
                    factor_id,
                    _LOCAL_PRINCIPAL_ID,
                )
                event = EventEnvelope.create(
                    "factor.revision.published.v1",
                    {"factor_id": factor_id, "revision": 1},
                    dedup_key=f"{factor_id}:1:research",
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="factor", aggregate_id=factor_id, connection=connection
                )
        factor = await self._read_json_artifact("factor", factor_id, "result")
        if factor is not None:
            factor["state"] = "PUBLISHED"
        return factor

    async def create_strategy(self, factor_id: str, name: str) -> dict[str, Any]:
        factor = await self._read_json_artifact("factor", factor_id, "result")
        if factor is None or not await self._factor_is_published(factor_id):
            raise ValueError("策略只能引用已发布的因子版本")
        strategy_id = new_uuid7()
        strategy = {
            "strategy_id": strategy_id,
            "revision": 1,
            "name": name.strip() or f"{factor['formula']} 策略",
            "state": "ACTIVE",
            "factor_id": factor_id,
            "snapshot_id": factor["snapshot_id"],
            "created_at": datetime.now(timezone.utc).isoformat(),
            "last_signal": self._signal_for_factor(factor),
        }
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await connection.fetchval(
                    "select data_profile_id from market.dataset_snapshots where snapshot_id = $1::uuid",
                    factor["snapshot_id"],
                )
                await connection.execute(
                    """
                    insert into strategy.strategies (
                        strategy_id, tenant_id, owner_principal_id, name, state, current_revision
                    ) values ($1::uuid, $2::uuid, $3::uuid, $4, 'ACTIVE', 1)
                    """,
                    strategy_id,
                    LOCAL_TENANT_ID,
                    _LOCAL_PRINCIPAL_ID,
                    strategy["name"],
                )
                revision_hash = self._hash_json(strategy)
                await connection.execute(
                    """
                    insert into strategy.strategy_revisions (
                        strategy_id, revision, factor_id, factor_revision, entry_rules, exit_rules,
                        data_profile_id, state, revision_hash
                    ) values ($1::uuid, 1, $2::uuid, 1, $3::jsonb, $4::jsonb, $5::uuid, 'PUBLISHED', $6)
                    """,
                    strategy_id,
                    factor_id,
                    json.dumps({"signal": "factor_target_exposure"}),
                    json.dumps({"signal": "factor_target_exposure_cross_zero"}),
                    profile_id,
                    revision_hash,
                )
                event = EventEnvelope.create(
                    "strategy.revision.published.v1",
                    {"strategy_id": strategy_id, "revision": 1},
                    dedup_key=f"{strategy_id}:1",
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="strategy", aggregate_id=strategy_id, connection=connection
                )
        await self._store_json_artifact("strategy", strategy_id, "result", strategy)
        return strategy

    async def list_strategies(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            "select strategy_id from strategy.strategies where tenant_id = $1::uuid order by created_at desc",
            LOCAL_TENANT_ID,
        )
        return [
            value
            for row in rows
            if (value := await self._read_json_artifact("strategy", str(row["strategy_id"]), "result")) is not None
        ]

    async def create_backtest(
        self, mode: str, resource_id: str, initial_cash: float, initial_position: float
    ) -> dict[str, Any]:
        if mode == "strategy":
            strategy = await self._read_json_artifact("strategy", resource_id, "result")
            factor_id = strategy["factor_id"] if strategy else None
        else:
            factor_id = resource_id
        factor = await self._read_json_artifact("factor", factor_id, "result") if factor_id else None
        if factor is None:
            raise ValueError("未找到可回测的因子或策略版本")
        replay = await self._replay_backtest(factor, initial_cash, initial_position)
        backtest_run_id = new_uuid7()
        result = {
            "run_id": backtest_run_id,
            "mode": mode,
            "resource_id": resource_id,
            "state": "COMPLETED",
            "factor_id": factor_id,
            "snapshot_id": factor["snapshot_id"],
            "snapshot_hash": factor["snapshot_hash"],
            "initial_cash": initial_cash,
            "initial_position": initial_position,
            **replay,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "fill_policy": "next_open_target_exposure_v1",
            "execution_assumptions": {
                "signal_timing": "factor value from bar t executes at open of bar t+1",
                "fees": "none",
                "slippage": "none",
                "lot_policy": "fractional quantity for MVP",
                "short_policy": "synthetic unmargined short exposure for MVP",
            },
        }
        pool = await self._get_pool()
        report = await self._store_json_artifact("backtest_run", backtest_run_id, "result", result)
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await self._ensure_backtest_profile(connection)
                await connection.execute(
                    """
                    insert into backtest.backtest_runs (
                        backtest_run_id, tenant_id, idempotency_key, resource_type, resource_id, resource_revision,
                        dataset_snapshot_id, backtest_profile_id, backtest_profile_revision, engine_id, state,
                        summary_metrics, started_at, finished_at
                    ) values ($1::uuid, $2::uuid, $3, $4, $5::uuid, 1, $6::uuid, $7::uuid, 1,
                              'deterministic_ohlc_v2', 'SUCCEEDED', $8::jsonb, now(), now())
                    """,
                    backtest_run_id,
                    LOCAL_TENANT_ID,
                    backtest_run_id,
                    "STRATEGY" if mode == "strategy" else "FACTOR",
                    resource_id,
                    factor["snapshot_id"],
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
        return result

    async def get_backtest(self, run_id: str) -> dict[str, Any] | None:
        return await self._read_json_artifact("backtest_run", run_id, "result")

    async def overview(self) -> dict[str, Any]:
        pool = await self._get_pool()
        counts = await pool.fetchrow(
            """
            select
                (select count(*) from factor.factor_runs where tenant_id = $1::uuid) as factor_runs,
                (select count(*) from factor.factor_definitions where tenant_id = $1::uuid) as factors,
                (select count(*) from factor.factor_revisions revision join factor.factor_definitions definition
                    on definition.factor_id = revision.factor_id
                  where definition.tenant_id = $1::uuid and revision.state = 'PUBLISHED') as published_factors,
                (select count(*) from strategy.strategies where tenant_id = $1::uuid) as strategies,
                (select count(*) from backtest.backtest_runs where tenant_id = $1::uuid) as backtests
            """,
            LOCAL_TENANT_ID,
        )
        return {**dict(counts), "updated_at": datetime.now(timezone.utc).isoformat()}

    @staticmethod
    def capabilities() -> dict[str, Any]:
        return MvpResearchService.capabilities()

    @staticmethod
    def engine_catalog() -> list[dict[str, object]]:
        return MvpResearchService.engine_catalog()

    async def close(self) -> None:
        await self._snapshots.close()
        await self._artifacts.close()
        await self._outbox.close()
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _persist_factor_run(self, value: dict[str, Any], *, idempotency_key: str) -> dict[str, Any]:
        snapshot_id = value["snapshot_id"]
        run_output = dict(value)
        candidates: list[dict[str, Any]] = []
        factor_artifacts: dict[str, StoredArtifact] = {}
        for candidate in value["candidates"]:
            persisted_id = str(uuid.uuid5(uuid.NAMESPACE_URL, candidate["factor_id"]))
            persisted = {**candidate, "factor_id": persisted_id}
            candidates.append(persisted)
            factor_artifacts[persisted_id] = await self._store_json_artifact(
                "factor", persisted_id, "result", persisted
            )
        run_output["candidates"] = candidates
        await self._store_json_artifact("factor_run", value["run_id"], "result", run_output)
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await self._ensure_search_profile(connection)
                await connection.execute(
                    """
                    insert into factor.factor_runs (
                        factor_run_id, tenant_id, idempotency_key, dataset_snapshot_id, search_profile_id,
                        search_profile_revision, engine_id, state, started_at, finished_at
                    ) values ($1::uuid, $2::uuid, $3, $4::uuid, $5::uuid, 1, $6, 'SUCCEEDED', now(), now())
                    """,
                    value["run_id"], LOCAL_TENANT_ID, idempotency_key, snapshot_id,
                    _SEARCH_PROFILE_ID, "deterministic_baseline_v1",
                )
                for candidate in candidates:
                    await self._write_factor_candidate(
                        connection, value["run_id"], snapshot_id, candidate, factor_artifacts[candidate["factor_id"]]
                    )
                await connection.execute(
                    """
                    insert into factor.factor_run_events (factor_run_id, sequence, event_id, event_type, payload)
                    values ($1::uuid, 1, $2::uuid, 'factor.run.completed', $3::jsonb)
                    """,
                    value["run_id"], new_uuid7(), json.dumps({"candidate_count": len(candidates)}),
                )
                event = EventEnvelope.create(
                    "factor.run.completed.v1",
                    {"factor_run_id": value["run_id"], "snapshot_id": snapshot_id},
                    dedup_key=value["run_id"],
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="factor_run", aggregate_id=value["run_id"], connection=connection
                )
        return run_output

    async def _write_factor_candidate(
        self, connection: Any, run_id: str, snapshot_id: str, candidate: dict[str, Any], artifact: StoredArtifact
    ) -> None:
        await connection.execute(
            """
            insert into factor.factor_definitions (
                factor_id, tenant_id, canonical_name, formula_hash, formula_tokens, formula_text, family, created_from_run_id
            ) values ($1::uuid, $2::uuid, $3, $4, $5::jsonb, $6, $7, $8::uuid)
            on conflict (factor_id) do nothing
            """,
            candidate["factor_id"], LOCAL_TENANT_ID, candidate["formula"],
            hashlib.sha256(candidate["formula"].encode()).hexdigest(),
            json.dumps([candidate["formula"]]), candidate["formula"], candidate["family"], run_id,
        )
        metrics = {**candidate["metrics"], "result_artifact_id": artifact.artifact_id}
        await connection.execute(
            """
            insert into factor.factor_revisions (
                factor_id, revision, dataset_snapshot_id, search_profile_id, search_profile_revision,
                state, formula_tokens, metrics, validation_state
            ) values ($1::uuid, 1, $2::uuid, $3::uuid, 1, 'VALIDATED', $4::jsonb, $5::jsonb, 'PASSED')
            on conflict (factor_id, revision) do nothing
            """,
            candidate["factor_id"], snapshot_id, _SEARCH_PROFILE_ID,
            json.dumps([candidate["formula"]]), json.dumps(metrics),
        )
        await connection.execute(
            """
            insert into factor.factor_validation_reports (
                validation_id, factor_id, factor_revision, dataset_snapshot_id, validator_engine,
                metrics, passed, report_artifact_id, report_hash
            ) values ($1::uuid, $2::uuid, 1, $3::uuid, 'deterministic_validation_v1', $4::jsonb, true, $5::uuid, $6)
            on conflict do nothing
            """,
            new_uuid7(), candidate["factor_id"], snapshot_id, json.dumps(candidate["metrics"]),
            artifact.artifact_id, artifact.sha256,
        )
        for name, raw in candidate["coefficient_summary"].items():
            if isinstance(raw, (int, float)):
                await connection.execute(
                    """
                    insert into factor.factor_coefficients (
                        factor_id, factor_revision, coefficient_name, effective_from, coefficient_value, source_run_id
                    ) values ($1::uuid, 1, $2, now(), $3, $4::uuid)
                    on conflict do nothing
                    """,
                    candidate["factor_id"], name, raw, run_id,
                )

    async def _ensure_data_profile(self, connection: Any, provider_id: str, asset_class: str) -> str:
        await connection.execute(
            """
            insert into market.provider_definitions (provider_id, source_kind, quality_tier)
            values ($1, 'PUBLIC', 'DISPLAY_ONLY')
            on conflict (provider_id) do nothing
            """,
            provider_id,
        )
        profile_id = await connection.fetchval(
            """
            select data_profile_id from market.data_profiles
             where provider_id = $1 and asset_class = $2 and effective_to is null
             order by effective_from desc limit 1
            """,
            provider_id, asset_class,
        )
        if profile_id is not None:
            return str(profile_id)
        profile_id = new_uuid7()
        await connection.execute(
            """
            insert into market.data_profiles (
                data_profile_id, provider_id, asset_class, profile_version, quality_tier,
                allow_research, allow_paper, allow_order_intent, effective_from
            ) values ($1::uuid, $2, $3, 'v1', 'DISPLAY_ONLY', true, false, false, now())
            """,
            profile_id, provider_id, asset_class,
        )
        return profile_id

    async def _ensure_search_profile(self, connection: Any) -> None:
        feature_hash = hashlib.sha256(b"deterministic-features-v1").hexdigest()
        operator_hash = hashlib.sha256(b"deterministic-operators-v1").hexdigest()
        await connection.execute(
            """
            insert into factor.feature_registry_versions (registry_id, version, features_json, source_ref, compatibility_hash)
            values ('deterministic_features', 'v1', $1::jsonb, 'builtin', $2)
            on conflict do nothing
            """,
            json.dumps(["CLOSE", "EMA_6", "EMA_20", "MOMENTUM_5"]), feature_hash,
        )
        await connection.execute(
            """
            insert into factor.operator_registry_versions (
                registry_id, version, operators_json, max_stack_depth, compatibility_hash
            ) values ('deterministic_operators', 'v1', $1::jsonb, 8, $2)
            on conflict do nothing
            """,
            json.dumps(["EMA_SPREAD", "MOMENTUM", "NEG_DEVIATION"]), operator_hash,
        )
        await connection.execute(
            """
            insert into factor.search_profiles (
                search_profile_id, revision, tenant_id, engine_id,
                feature_registry_id, feature_registry_version, operator_registry_id, operator_registry_version,
                hyperparameters, cost_model, walk_forward_config, profile_hash
            ) values ($1::uuid, 1, $2::uuid, 'deterministic_baseline_v1',
                      'deterministic_features', 'v1', 'deterministic_operators', 'v1',
                      '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, $3)
            on conflict do nothing
            """,
            _SEARCH_PROFILE_ID, LOCAL_TENANT_ID,
            hashlib.sha256(b"deterministic-search-profile-v1").hexdigest(),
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

    async def _store_parquet_artifact(
        self, aggregate_type: str, aggregate_id: str, role: str, rows: tuple[dict[str, Any], ...]
    ) -> StoredArtifact:
        import pyarrow as pa
        import pyarrow.parquet as pq

        buffer = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(list(rows)), buffer, compression="zstd")
        return await self._store_artifact(aggregate_type, aggregate_id, role, buffer.getvalue(), "application/x-parquet")

    async def _store_json_artifact(
        self, aggregate_type: str, aggregate_id: str, role: str, payload: dict[str, Any]
    ) -> StoredArtifact:
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return await self._store_artifact(aggregate_type, aggregate_id, role, raw, "application/json")

    async def _store_artifact(
        self, aggregate_type: str, aggregate_id: str, role: str, content: bytes, content_type: str
    ) -> StoredArtifact:
        artifact = await self._artifact_store.put_immutable(
            content,
            tenant_id=LOCAL_TENANT_ID,
            artifact_id=new_uuid7(),
            kind=f"{aggregate_type}.{role}",
            content_type=content_type,
            retention_class="research-audit",
        )
        artifact = await self._artifacts.register(
            artifact,
            metadata={"aggregate_type": aggregate_type, "aggregate_id": aggregate_id, "role": role},
        )
        pool = await self._get_pool()
        await pool.execute(
            """
            insert into core.artifact_links (tenant_id, aggregate_type, aggregate_id, role, artifact_id)
            values ($1::uuid, $2, $3, $4, $5::uuid)
            on conflict (tenant_id, aggregate_type, aggregate_id, role) do update
                set artifact_id = excluded.artifact_id, created_at = now()
            """,
            LOCAL_TENANT_ID, aggregate_type, aggregate_id, role, artifact.artifact_id,
        )
        return artifact

    async def _read_json_artifact(
        self, aggregate_type: str, aggregate_id: str | None, role: str
    ) -> dict[str, Any] | None:
        if not aggregate_id:
            return None
        pool = await self._get_pool()
        artifact_id = await pool.fetchval(
            """
            select artifact_id from core.artifact_links
             where tenant_id = $1::uuid and aggregate_type = $2 and aggregate_id = $3 and role = $4
            """,
            LOCAL_TENANT_ID, aggregate_type, aggregate_id, role,
        )
        if artifact_id is None:
            return None
        artifact = await self._artifacts.find(str(artifact_id))
        if artifact is None:
            return None
        return json.loads((await self._artifact_store.open_verified(artifact)).decode("utf-8"))

    async def _read_parquet_rows(self, artifact_id: str) -> tuple[dict[str, Any], ...]:
        """Read only an artifact registered in PG and verified by its SHA-256."""
        import pyarrow.parquet as pq

        artifact = await self._artifacts.find(artifact_id)
        if artifact is None:
            raise ValueError("dataset snapshot Parquet artifact is unavailable")
        raw = await self._artifact_store.open_verified(artifact)
        rows = tuple(pq.read_table(io.BytesIO(raw)).to_pylist())
        if not rows:
            raise ValueError("dataset snapshot contains no bars")
        return rows

    async def _replay_backtest(
        self, factor: dict[str, Any], initial_cash: float, initial_position: float
    ) -> dict[str, Any]:
        pool = await self._get_pool()
        artifact_id = await pool.fetchval(
            "select parquet_artifact_id from market.dataset_snapshots where snapshot_id = $1::uuid and state = 'READY'",
            factor["snapshot_id"],
        )
        if artifact_id is None:
            raise ValueError("backtest requires a READY dataset snapshot")
        bars = await self._read_parquet_rows(str(artifact_id))
        return replay_ohlc_backtest(
            bars=bars,
            positions=list(factor["positions"]),
            initial_cash=initial_cash,
            initial_position=initial_position,
        )

    async def _existing_factor_run(self, idempotency_key: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        run_id = await pool.fetchval(
            """
            select factor_run_id from factor.factor_runs
             where tenant_id = $1::uuid and idempotency_key = $2
            """,
            LOCAL_TENANT_ID,
            idempotency_key,
        )
        return await self.get_run(str(run_id)) if run_id is not None else None

    async def _factor_is_published(self, factor_id: str) -> bool:
        pool = await self._get_pool()
        state = await pool.fetchval(
            "select state from factor.factor_revisions where factor_id = $1::uuid and revision = 1", factor_id
        )
        return state == "PUBLISHED"

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._guard:
            if self._pool is None:
                import asyncpg

                self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=4)
        return self._pool

    @staticmethod
    def _hash_json(value: dict[str, Any]) -> str:
        return hashlib.sha256(json.dumps(value, sort_keys=True).encode("utf-8")).hexdigest()

    @staticmethod
    def _signal_for_factor(factor: dict[str, Any]) -> dict[str, Any]:
        exposure = float(factor["positions"][-1]) if "positions" in factor else float(factor["coefficient_summary"]["target_exposure"])
        return {
            "direction": "LONG" if exposure > 0.05 else "SHORT" if exposure < -0.05 else "FLAT",
            "target_exposure": round(exposure, 4),
            "factor_id": factor["factor_id"],
            "revision": factor["revision"],
            "snapshot_id": factor["snapshot_id"],
        }


__all__ = ["PostgresResearchService", "ResearchDataPendingError", "ResearchEngineUnavailableError"]
