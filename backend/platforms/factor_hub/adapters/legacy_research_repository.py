"""Legacy factor metadata and atomic persistence, without artifact IO."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
import hashlib
import json
from typing import Any
import uuid

from platforms.factor_hub.domain.legacy_research import ResearchEngineUnavailableError
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID, PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.ports.artifact_store import StoredArtifact

_SEARCH_PROFILE_ID = "00000000-0000-0000-0000-000000000020"


class LegacyResearchRepository:
    def __init__(self, get_pool: Callable[[], Awaitable[Any]], outbox: PostgresOutboxRepository) -> None:
        self._get_pool = get_pool
        self._outbox = outbox

    async def persist_factor_run(
        self, value: dict[str, Any], candidates: list[dict[str, Any]],
        factor_artifacts: dict[str, StoredArtifact], *, idempotency_key: str,
    ) -> None:
        snapshot_id = value["snapshot_id"]
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await self._ensure_search_profile(connection, value.get("engine_id", "deterministic_baseline_v1"))
                await connection.execute(
                    """
                    insert into factor.factor_runs (
                        factor_run_id, tenant_id, idempotency_key, dataset_snapshot_id, search_profile_id,
                        search_profile_revision, engine_id, state, started_at, finished_at
                    ) values ($1::uuid, $2::uuid, $3, $4::uuid, $5::uuid, 1, $6, 'SUCCEEDED', now(), now())
                    """,
                    value["run_id"], LOCAL_TENANT_ID, idempotency_key, snapshot_id,
                    profile_id, value.get("engine_id", "deterministic_baseline_v1"),
                )
                for candidate in candidates:
                    await self._write_factor_candidate(
                        connection, value["run_id"], snapshot_id, candidate, factor_artifacts[candidate["factor_id"]],
                        profile_id=profile_id,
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

    async def _write_factor_candidate(
        self,
        connection: Any,
        run_id: str,
        snapshot_id: str,
        candidate: dict[str, Any],
        artifact: StoredArtifact,
        *,
        profile_id: str,
    ) -> None:
        formula_tokens = candidate.get("formula_tokens") or [candidate["formula"]]
        formula_hash = self._formula_hash(formula_tokens)
        await connection.execute(
            """
            insert into factor.factor_definitions (
                factor_id, tenant_id, canonical_name, formula_hash, formula_tokens, formula_text, family, created_from_run_id
            ) values ($1::uuid, $2::uuid, $3, $4, $5::jsonb, $6, $7, $8::uuid)
            on conflict (tenant_id, formula_hash) do nothing
            """,
            candidate["factor_id"], LOCAL_TENANT_ID, candidate["formula"],
            formula_hash,
            json.dumps(formula_tokens), candidate["formula"], candidate["family"], run_id,
        )
        canonical_factor_id = await connection.fetchval(
            """
            select factor_id from factor.factor_definitions
             where tenant_id = $1::uuid and formula_hash = $2
            """,
            LOCAL_TENANT_ID, formula_hash,
        )
        if str(canonical_factor_id) != candidate["factor_id"]:
            raise ValueError("factor identity changed while persisting a factor run; retry the run")
        revision = int(candidate["revision"])
        metrics = {**candidate["metrics"], "result_artifact_id": artifact.artifact_id}
        await connection.execute(
            """
            insert into factor.factor_revisions (
                factor_id, revision, dataset_snapshot_id, search_profile_id, search_profile_revision,
                state, formula_tokens, metrics, validation_state
            ) values ($1::uuid, $2, $3::uuid, $4::uuid, 1, 'DRAFT', $5::jsonb, $6::jsonb, 'NOT_RUN')
            """,
            candidate["factor_id"], revision, snapshot_id, profile_id,
            json.dumps(formula_tokens), json.dumps(metrics),
        )
        await connection.execute(
            """
            insert into factor.factor_validation_reports (
                validation_id, factor_id, factor_revision, dataset_snapshot_id, validator_engine,
                metrics, passed, report_artifact_id, report_hash
            ) values ($1::uuid, $2::uuid, $3, $4::uuid, $5, $6::jsonb, false, $7::uuid, $8)
            on conflict do nothing
            """,
            new_uuid7(), candidate["factor_id"], revision, snapshot_id,
            "legacy-calculation-summary-v1",
            json.dumps({"validation_origin":"LEGACY","validation_state":"NOT_RUN","reason":"NOT_INDEPENDENTLY_VALIDATED",
                        "legacy_engine_metrics":candidate["metrics"]}), artifact.artifact_id, artifact.sha256,
        )
        for name, raw in candidate["coefficient_summary"].items():
            if isinstance(raw, (int, float)):
                await connection.execute(
                    """
                    insert into factor.factor_coefficients (
                        factor_id, factor_revision, coefficient_name, effective_from, coefficient_value, source_run_id
                    ) values ($1::uuid, $2, $3, now(), $4, $5::uuid)
                    on conflict do nothing
                    """,
                    candidate["factor_id"], revision, name, raw, run_id,
                )

    async def prepare_factor_candidates(self, raw_candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Resolve each formula to one durable definition and its next revision.

        The formula identity is stable across snapshots.  A new training run is
        therefore a new *revision*, not a duplicate factor definition.  This
        prevents the ``tenant_id + formula_hash`` uniqueness rule from turning
        a valid repeatable search into a 500 response.
        """
        pool = await self._get_pool()
        prepared: list[dict[str, Any]] = []
        seen_hashes: set[str] = set()
        async with pool.acquire() as connection:
            for raw in raw_candidates:
                formula_tokens = raw.get("formula_tokens") or [raw["formula"]]
                formula_hash = self._formula_hash(formula_tokens)
                if formula_hash in seen_hashes:
                    continue
                seen_hashes.add(formula_hash)
                row = await connection.fetchrow(
                    """
                    select definition.factor_id, coalesce(max(revision.revision), 0) as latest_revision
                      from factor.factor_definitions definition
                 left join factor.factor_revisions revision on revision.factor_id = definition.factor_id
                     where definition.tenant_id = $1::uuid and definition.formula_hash = $2
                  group by definition.factor_id
                    """,
                    LOCAL_TENANT_ID, formula_hash,
                )
                factor_id = str(row["factor_id"]) if row is not None else str(
                    uuid.uuid5(uuid.NAMESPACE_URL, f"factor:{formula_hash}")
                )
                revision = int(row["latest_revision"] or 0) + 1 if row is not None else 1
                prepared.append({
                    **raw,
                    "factor_id": factor_id,
                    "revision": revision,
                    "formula_tokens": formula_tokens,
                })
        return prepared

    @staticmethod
    def _formula_hash(formula_tokens: list[Any]) -> str:
        return hashlib.sha256(json.dumps(formula_tokens, sort_keys=True).encode()).hexdigest()

    async def _ensure_search_profile(self, connection: Any, engine_id: str = "deterministic_baseline_v1") -> str:
        if engine_id != "deterministic_baseline_v1":
            raise ResearchEngineUnavailableError("Only legacy baseline profiles can be created here")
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
        return _SEARCH_PROFILE_ID

    async def factor_run_rows(self) -> Any:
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
        return rows

    async def active_run_id(self) -> Any:
        pool = await self._get_pool()
        value = await pool.fetchval(
            """
            select factor_run_id
              from factor.factor_runs
             where tenant_id = $1::uuid and state in ('PENDING', 'RUNNING')
             order by created_at desc
             limit 1
            """,
            LOCAL_TENANT_ID,
        )
        return value

    async def factor_rows(self) -> Any:
        pool = await self._get_pool()
        rows = await pool.fetch(
            """
            select definition.factor_id, revision.revision, revision.state
             from factor.factor_definitions definition
              join factor.factor_revisions revision on revision.factor_id = definition.factor_id
             where definition.tenant_id = $1::uuid
               and revision.state <> 'REVOKED'
               and revision.revision = (
                    select max(latest.revision)
                      from factor.factor_revisions latest
                     where latest.factor_id = definition.factor_id
               )
             order by definition.created_at desc
            """,
            LOCAL_TENANT_ID,
        )
        return rows

    async def existing_run_id(self, idempotency_key: str) -> Any:
        pool = await self._get_pool()
        run_id = await pool.fetchval(
            """
            select factor_run_id from factor.factor_runs
             where tenant_id = $1::uuid and idempotency_key = $2
            """,
            LOCAL_TENANT_ID,
            idempotency_key,
        )
        return run_id

    async def factor_is_published(self, factor_id: str, revision: int | None = None) -> bool:
        pool = await self._get_pool()
        state = await pool.fetchval(
            """
            select state from factor.factor_revisions
             where factor_id = $1::uuid
               and revision = coalesce($2, (select max(latest.revision) from factor.factor_revisions latest where latest.factor_id = $1::uuid))
            """,
            factor_id, revision,
        )
        return state == "PUBLISHED"


    async def factor_market_context(self, factor_id: str, factor_revision: int) -> Any:
        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select fr.revision as factor_revision, fr.dataset_snapshot_id as snapshot_id, dp.data_profile_id,
                   dp.provider_id, dp.asset_class, member.instrument_id, member.timeframe
              from factor.factor_revisions fr
              join market.dataset_snapshots ds on ds.snapshot_id = fr.dataset_snapshot_id and ds.state = 'READY'
              join market.data_profiles dp on dp.data_profile_id = ds.data_profile_id
              join market.dataset_snapshot_members member on member.snapshot_id = ds.snapshot_id
             where fr.factor_id = $1::uuid and fr.revision = $2
             order by member.timeframe asc limit 1
            """,
            factor_id, factor_revision,
        )
        return row

    async def ready_snapshot_artifact(self, snapshot_id: str) -> Any:
        pool = await self._get_pool()
        artifact_id = await pool.fetchval(
            "select parquet_artifact_id from market.dataset_snapshots where snapshot_id = $1::uuid and state = 'READY'",
            snapshot_id,
        )
        return artifact_id

    async def factor_engine(self, factor_id: str) -> Any:
        pool = await self._get_pool()
        engine=await pool.fetchval("select engine_id from factor.factor_definitions where factor_id=$1::uuid and tenant_id=$2::uuid",factor_id,LOCAL_TENANT_ID)
        return engine

    async def revoke_legacy_factor(self, factor_id: str) -> dict[str, Any] | None:
        """Hide a factor and revoke it while keeping immutable research evidence."""
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                engine = await connection.fetchval(
                    """
                    select engine_id from factor.factor_definitions
                     where factor_id = $1::uuid and tenant_id = $2::uuid
                    """,
                    factor_id, LOCAL_TENANT_ID,
                )
                if engine is None:
                    return None
                if engine!="legacy":
                    from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
                    raise MiningConflict("F1 revocation requires an explicit revision and reference checks")
                references = await connection.fetchval(
                    """
                    select count(*)
                      from strategy.strategy_revisions revision
                      join strategy.strategies strategy on strategy.strategy_id = revision.strategy_id
                     where revision.factor_id = $1::uuid and strategy.tenant_id = $2::uuid
                    """,
                    factor_id, LOCAL_TENANT_ID,
                )
                if int(references or 0) > 0:
                    raise ValueError(
                        f"该因子已被 {references} 个策略版本引用，不能删除；请先为相关策略选择替代因子。"
                    )
                await connection.execute(
                    """
                    update factor.factor_revisions
                       set state = 'REVOKED', revoked_at = coalesce(revoked_at, now())
                     where factor_id = $1::uuid and state <> 'REVOKED'
                    """,
                    factor_id,
                )
                await connection.execute(
                    """
                    update factor.factor_publications
                       set state = 'REVOKED', reason = coalesce(reason, 'deleted from research catalog')
                     where factor_id = $1::uuid and state <> 'REVOKED'
                    """,
                    factor_id,
                )
                event = EventEnvelope.create(
                    "factor.revision.revoked.v1",
                    {"factor_id": factor_id, "reason": "deleted_from_research_catalog"},
                    dedup_key=f"{factor_id}:deleted",
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="factor", aggregate_id=factor_id, connection=connection
                )
        return {"factor_id": factor_id, "state": "REVOKED"}


    async def calendar_sessions(self, calendar_id: str, calendar_version: str, start_at: Any, end_at: Any) -> Any:
        pool = await self._get_pool()
        sessions = await pool.fetch("""
            select min(open_at) as open_at from market.market_calendar_sessions
            where calendar_id=$1 and calendar_version=$2 and is_trading_day=true
              and trading_date >= $3::timestamptz::date - 1 and trading_date <= $4::timestamptz::date + 1
            group by trading_date order by open_at
        """, calendar_id, calendar_version,
            start_at, end_at)
        return sessions

    async def overview_counts(self) -> Any:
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
        return counts
