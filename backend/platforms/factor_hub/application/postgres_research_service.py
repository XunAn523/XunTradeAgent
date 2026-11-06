"""Durable MVP factor, strategy, and backtest façade.

The deterministic formula engine remains intentionally small, but its inputs and
outputs are persisted as a dataset snapshot plus immutable artifacts.  PostgreSQL
is the lifecycle authority; no user-visible run is reconstructed from an
in-process dictionary after it has been committed.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from platforms.data_hub.application.market_data_collector import MarketDataCollector
from platforms.data_hub.application.query_bars import MarketQueryService
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService, SnapshotRequest
from platforms.data_hub.domain.data_use import DataUse
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.application.mvp_research_service import (
    MvpResearchService,
    ResearchDataPendingError,
    ResearchEngineUnavailableError,
)
from platforms.factor_hub.adapters.legacy_alpha_history import LegacyAlphaHistory
from platforms.factor_hub.adapters.legacy_research_repository import LegacyResearchRepository
from platforms.factor_hub.adapters.legacy_research_artifacts import LegacyResearchArtifacts
from platforms.factor_hub.domain.legacy_research import deterministic_run_from_snapshot, replay_ohlc_backtest
from platforms.factor_hub.application.strategy_runtime import (
    default_entry_rules,
    default_exit_rules,
    normalize_risk_rules,
    positions_for_strategy,
    strategy_signal,
)
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID, PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.ports.artifact_store import ArtifactStore, StoredArtifact


_LOCAL_PRINCIPAL_ID = "00000000-0000-0000-0000-000000000002"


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
        self._database_url = database_url
        self._snapshots = snapshots
        self._outbox = PostgresOutboxRepository(database_url)
        self._pool: Any | None = None
        self._guard = asyncio.Lock()
        self._artifact_io = LegacyResearchArtifacts(database_url, artifact_store, self._get_pool)
        self._legacy_history = LegacyAlphaHistory(self._get_pool)
        self._repository = LegacyResearchRepository(self._get_pool, self._outbox)

    async def create_factor_run(
        self,
        provider_id: str,
        instrument_id: str,
        timeframe: CanonicalTimeframe,
        bar_limit: int,
        engine_id: str = "deterministic_baseline_v1",
        train_steps: int = 24,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        key = idempotency_key or new_uuid7()
        existing = await self._existing_factor_run(key)
        if existing is not None:
            return existing
        if engine_id not in {"deterministic_baseline_v1", "alpha_master_rl_v1"}:
            raise ResearchEngineUnavailableError(f"unknown factor engine: {engine_id}")
        if engine_id == "alpha_master_rl_v1":
            raise ResearchEngineUnavailableError("AlphaMaster is NOT_ENABLED for new searches; historical reports remain readable")
        snapshot = await self._snapshots.create(
            SnapshotRequest(
                provider_id=provider_id,
                instrument_id=instrument_id,
                timeframe=timeframe,
                min_bars=max(40, min(bar_limit, 10_000)),
                max_bars=min(max(bar_limit, 40), 10_000),
            ),
            idempotency_key=f"factor-input:{key}",
        )
        bars = await self._read_parquet_rows(snapshot["parquet_artifact_id"])
        result = deterministic_run_from_snapshot(
            run_id=new_uuid7(),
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

    async def preflight_data(self, snapshot_id: str, *, warmup: int = 20, horizon: int = 1, gap: int = 0) -> dict:
        from platforms.factor_hub.domain.research_input import InputProtocol, preflight
        snapshot = await self._snapshots.authorize(snapshot_id, DataUse.FACTOR)
        bars = await self._read_parquet_rows(snapshot["parquet_artifact_id"])
        calendar = snapshot["provenance"].get("calendar", {})
        pool = await self._get_pool()
        sessions = await pool.fetch("""
            select min(open_at) as open_at from market.market_calendar_sessions
            where calendar_id=$1 and calendar_version=$2 and is_trading_day=true
              and trading_date >= $3::timestamptz::date - 1 and trading_date <= $4::timestamptz::date + 1
            group by trading_date order by open_at
        """, calendar.get("market_calendar_id", "UNKNOWN"), calendar.get("version", "UNKNOWN"),
            datetime.fromisoformat(bars[0]["open_time"]), datetime.fromisoformat(bars[-1]["open_time"]))
        expected = [row["open_at"].isoformat() for row in sessions if row["open_at"] is not None
                    and datetime.fromisoformat(bars[0]["open_time"]) <= row["open_at"] <= datetime.fromisoformat(bars[-1]["open_time"])]
        report = preflight(bars, expected, InputProtocol(warmup=warmup, horizon=horizon, gap=gap))
        if any(row["timeframe"] != "1d" for row in bars):
            report["formal_ready"] = False
            report["reasons"].append("F1_DAILY_CALENDAR_REQUIRED")
        return {"snapshot_id": snapshot_id, "snapshot_hash": snapshot["snapshot_hash"], **report}

    async def list_runs(self) -> list[dict[str, Any]]:
        rows = await self._repository.factor_run_rows()
        return [value for row in rows if (value := await self.get_run(str(row["factor_run_id"]))) is not None]

    async def get_active_factor_run(self) -> dict[str, Any] | None:
        """Return the newest unfinished run without loading historical candidates.

        Old unfinished runs stay visible as unmanaged history. This service
        does not recover or claim ownership of an old AlphaMaster process.
        """
        value = await self._repository.active_run_id()
        return await self.get_run(str(value)) if value is not None else None

    async def get_run(self, run_id: str) -> dict[str, Any] | None:
        # A historical GET never imports worker output or changes validation.
        value = await self._read_json_artifact("factor_run", run_id, "result")
        return await self._legacy_history.project(value) if value is not None else None

    async def cancel_factor_run(self, run_id: str) -> dict[str, Any] | None:
        # No new Alpha worker can be created, so this API owns no old process.
        # Keep the historical response, with explicit unmanaged diagnostics.
        return await self.get_run(run_id)

    async def list_factors(self) -> list[dict[str, Any]]:
        rows = await self._repository.factor_rows()
        values: list[dict[str, Any]] = []
        for row in rows:
            try:
                factor = await self._read_factor_revision_artifact(str(row["factor_id"]), int(row["revision"]))
            except Exception:  # noqa: BLE001
                # Historical artifacts may reside in an optional object store
                # that is temporarily offline.  Do not make a failed history
                # card block engine discovery or a new factor training run.
                continue
            if factor is not None:
                factor["revision"] = row["revision"]
                factor["state"] = row["state"]
                values.append(factor)
        return values

    async def publish_factor(self, factor_id: str) -> dict[str, Any] | None:
        engine = await self._repository.factor_engine(factor_id)
        if engine is None:
            return None
        from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
        raise MiningConflict("Publication requires an explicit revision and independent F1 report; LEGACY states are historical only")

    async def delete_factor(self, factor_id: str) -> dict[str, Any] | None:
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

    async def create_strategy(
        self,
        factor_id: str,
        name: str,
        risk_rules: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        clean_name = name.strip()
        factor = await self._read_json_artifact("factor", factor_id, "result")
        if factor is not None:
            self._require_legacy_evaluator(factor)
        if factor is None or not await self._factor_is_published(factor_id, int(factor.get("revision", 1))):
            raise ValueError("strategy requires a published factor revision")
        clean_name = clean_name or f"{factor['formula']} strategy"
        context = await self._strategy_market_context(factor_id, int(factor.get("revision", 1)))
        key = idempotency_key or new_uuid7()
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                previous = await connection.fetchval(
                    "select resource_id from core.idempotency_keys where tenant_id = $1::uuid and scope = 'strategy.create' and idempotency_key = $2",
                    LOCAL_TENANT_ID, key,
                )
                if previous is not None:
                    existing = await self.get_strategy(str(previous))
                    if existing is not None:
                        return existing
                conflict = await connection.fetchval(
                    "select 1 from strategy.strategies where tenant_id = $1::uuid and lower(name) = lower($2)",
                    LOCAL_TENANT_ID, clean_name,
                )
                if conflict:
                    raise ValueError("strategy name already exists")
                strategy_id = new_uuid7()
                entry_rules, exit_rules, normalized_risk = default_entry_rules(), default_exit_rules(), normalize_risk_rules(risk_rules)
                await connection.execute(
                    """
                    insert into strategy.strategies (
                        strategy_id, tenant_id, owner_principal_id, name, state, current_revision
                    ) values ($1::uuid, $2::uuid, $3::uuid, $4, 'ACTIVE', 1)
                    """,
                    strategy_id, LOCAL_TENANT_ID, _LOCAL_PRINCIPAL_ID, clean_name,
                )
                revision_hash = self._hash_json({
                    "strategy_id": strategy_id, "revision": 1, "factor_id": factor_id,
                    "entry_rules": entry_rules, "exit_rules": exit_rules, "risk_rules": normalized_risk,
                })
                await connection.execute(
                    """
                    insert into strategy.strategy_revisions (
                        strategy_id, revision, factor_id, factor_revision, entry_rules, exit_rules,
                        risk_rules, data_profile_id, state, revision_hash
                    ) values ($1::uuid, 1, $2::uuid, $3, $4::jsonb, $5::jsonb, $6::jsonb, $7::uuid, 'PUBLISHED', $8)
                    """,
                    strategy_id, factor_id, context["factor_revision"], json.dumps(entry_rules), json.dumps(exit_rules),
                    json.dumps(normalized_risk), context["data_profile_id"], revision_hash,
                )
                await connection.execute(
                    """
                    insert into strategy.strategy_publications (
                        publication_id, strategy_id, strategy_revision, channel, state, approved_by, approved_at
                    ) values ($1::uuid, $2::uuid, 1, 'RESEARCH', 'PUBLISHED', $3::uuid, now())
                    on conflict (strategy_id, strategy_revision, channel) do update
                        set state = 'PUBLISHED', approved_by = excluded.approved_by, approved_at = excluded.approved_at
                    """,
                    new_uuid7(), strategy_id, _LOCAL_PRINCIPAL_ID,
                )
                event = EventEnvelope.create(
                    "strategy.revision.published.v1", {"strategy_id": strategy_id, "revision": 1},
                    dedup_key=f"{strategy_id}:1", tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(event, aggregate_type="strategy", aggregate_id=strategy_id, connection=connection)
                await connection.execute(
                    """
                    insert into core.idempotency_keys (
                        tenant_id, scope, idempotency_key, request_hash, resource_type, resource_id, expires_at
                    ) values ($1::uuid, 'strategy.create', $2, $3, 'strategy', $4::uuid, now() + interval '7 days')
                    """,
                    LOCAL_TENANT_ID, key,
                    hashlib.sha256(f"{factor_id}:{clean_name}:{json.dumps(normalized_risk, sort_keys=True)}".encode()).hexdigest(),
                    strategy_id,
                )
        await self._store_json_artifact("strategy", strategy_id, "definition", {
            "strategy_id": strategy_id, "revision": 1, "name": clean_name, "factor_id": factor_id,
            "entry_rules": entry_rules, "exit_rules": exit_rules, "risk_rules": normalized_risk,
            "deployment_channel": "RESEARCH", "created_at": datetime.now(timezone.utc).isoformat(),
        })
        try:
            return await self.evaluate_strategy(strategy_id)
        except ResearchDataPendingError:
            # Registration and publication are durable even when the next
            # closed-bar snapshot is still being collected.
            return (await self.get_strategy(strategy_id)) or {"strategy_id": strategy_id, "state": "ACTIVE"}

    async def list_strategies(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            "select strategy_id from strategy.strategies where tenant_id = $1::uuid order by created_at desc",
            LOCAL_TENANT_ID,
        )
        return [value for row in rows if (value := await self.get_strategy(str(row["strategy_id"]))) is not None]

    async def get_strategy(self, strategy_id: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select s.strategy_id, s.name, s.state as strategy_state, s.current_revision, s.created_at, s.updated_at,
                   s.last_evaluated_at, s.last_signal_at, r.factor_id, r.factor_revision, r.entry_rules, r.exit_rules,
                   r.risk_rules, r.revision_note, r.state as revision_state, fr.dataset_snapshot_id as snapshot_id,
                   ds.snapshot_hash, dp.provider_id, dp.asset_class, member.instrument_id, member.timeframe
              from strategy.strategies s
              join strategy.strategy_revisions r on r.strategy_id = s.strategy_id and r.revision = s.current_revision
              join factor.factor_revisions fr on fr.factor_id = r.factor_id and fr.revision = r.factor_revision
              join market.dataset_snapshots ds on ds.snapshot_id = fr.dataset_snapshot_id
              join market.data_profiles dp on dp.data_profile_id = r.data_profile_id
              join market.dataset_snapshot_members member on member.snapshot_id = fr.dataset_snapshot_id
             where s.strategy_id = $1::uuid and s.tenant_id = $2::uuid
             order by member.timeframe asc
             limit 1
            """,
            strategy_id, LOCAL_TENANT_ID,
        )
        if row is None:
            return None
        recent_rows = await pool.fetch(
            """
            select signal_artifact_id from strategy.strategy_signal_runs
             where strategy_id = $1::uuid and strategy_revision = $2 and state = 'SUCCEEDED'
             order by generated_at desc limit 8
            """,
            strategy_id, row["current_revision"],
        )
        signals: list[dict[str, Any]] = []
        for signal_row in recent_rows:
            artifact_id = signal_row["signal_artifact_id"]
            if artifact_id is None:
                continue
            signal = await self._artifact_io.read_json_id(str(artifact_id))
            if signal is not None:
                signals.append(signal)
        return {
            "strategy_id": str(row["strategy_id"]), "revision": row["current_revision"], "name": row["name"],
            "state": row["strategy_state"], "revision_state": row["revision_state"], "deployment_channel": "RESEARCH",
            "factor_id": str(row["factor_id"]), "factor_revision": row["factor_revision"], "snapshot_id": str(row["snapshot_id"]),
            "snapshot_hash": row["snapshot_hash"], "provider_id": row["provider_id"], "asset_class": row["asset_class"],
            "instrument_id": row["instrument_id"], "timeframe": row["timeframe"],
            "entry_rules": self._json_object(row["entry_rules"]),
            "exit_rules": self._json_object(row["exit_rules"]),
            "risk_rules": normalize_risk_rules(self._json_object(row["risk_rules"])),
            "revision_note": row["revision_note"],
            "created_at": row["created_at"].isoformat(), "updated_at": row["updated_at"].isoformat(),
            "last_evaluated_at": row["last_evaluated_at"].isoformat() if row["last_evaluated_at"] else None,
            "last_signal_at": row["last_signal_at"].isoformat() if row["last_signal_at"] else None,
            "last_signal": signals[0] if signals else None, "signal_count": await pool.fetchval(
                "select count(*) from strategy.strategy_signal_runs where strategy_id = $1::uuid and strategy_revision = $2",
                strategy_id, row["current_revision"],
            ), "recent_signals": signals,
        }

    async def set_strategy_state(self, strategy_id: str, state: str) -> dict[str, Any]:
        if state not in {"ACTIVE", "PAUSED", "ARCHIVED"}:
            raise ValueError("strategy state must be ACTIVE, PAUSED or ARCHIVED")
        pool = await self._get_pool()
        result = await pool.execute(
            "update strategy.strategies set state = $1, updated_at = now() where strategy_id = $2::uuid and tenant_id = $3::uuid",
            state, strategy_id, LOCAL_TENANT_ID,
        )
        if result == "UPDATE 0":
            raise ValueError("strategy was not found")
        value = await self.get_strategy(strategy_id)
        if value is None:
            raise ValueError("strategy was not found")
        return value

    async def create_strategy_revision(
        self, strategy_id: str, factor_id: str, risk_rules: dict[str, Any] | None, note: str | None = None,
    ) -> dict[str, Any]:
        strategy = await self.get_strategy(strategy_id)
        factor = await self._read_json_artifact("factor", factor_id, "result")
        if strategy is None:
            raise ValueError("strategy was not found")
        if factor is None or not await self._factor_is_published(factor_id, int(factor.get("revision", 1))):
            raise ValueError("strategy revision requires a published factor")
        self._require_legacy_evaluator(factor)
        context = await self._strategy_market_context(factor_id, int(factor.get("revision", 1)))
        risk = normalize_risk_rules(risk_rules)
        revision = int(strategy["revision"]) + 1
        entry_rules, exit_rules = default_entry_rules(), default_exit_rules()
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                revision_hash = self._hash_json({"strategy_id": strategy_id, "revision": revision, "factor_id": factor_id, "risk_rules": risk})
                await connection.execute(
                    """
                    insert into strategy.strategy_revisions (
                        strategy_id, revision, factor_id, factor_revision, entry_rules, exit_rules,
                        risk_rules, revision_note, data_profile_id, state, revision_hash
                    ) values ($1::uuid, $2, $3::uuid, $4, $5::jsonb, $6::jsonb, $7::jsonb, $8, $9::uuid, 'PUBLISHED', $10)
                    """,
                    strategy_id, revision, factor_id, context["factor_revision"], json.dumps(entry_rules), json.dumps(exit_rules),
                    json.dumps(risk), (note or "").strip() or None, context["data_profile_id"], revision_hash,
                )
                await connection.execute(
                    """
                    insert into strategy.strategy_publications (
                        publication_id, strategy_id, strategy_revision, channel, state, approved_by, approved_at
                    ) values ($1::uuid, $2::uuid, $3, 'RESEARCH', 'PUBLISHED', $4::uuid, now())
                    on conflict (strategy_id, strategy_revision, channel) do update
                        set state = 'PUBLISHED', approved_by = excluded.approved_by, approved_at = excluded.approved_at
                    """,
                    new_uuid7(), strategy_id, revision, _LOCAL_PRINCIPAL_ID,
                )
                await connection.execute(
                    "update strategy.strategies set current_revision = $1, state = 'ACTIVE', updated_at = now() where strategy_id = $2::uuid",
                    revision, strategy_id,
                )
                event = EventEnvelope.create(
                    "strategy.revision.published.v1", {"strategy_id": strategy_id, "revision": revision},
                    dedup_key=f"{strategy_id}:{revision}", tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(event, aggregate_type="strategy", aggregate_id=strategy_id, connection=connection)
        try:
            return await self.evaluate_strategy(strategy_id)
        except ResearchDataPendingError:
            return (await self.get_strategy(strategy_id)) or {"strategy_id": strategy_id, "state": "ACTIVE"}

    async def evaluate_strategy(self, strategy_id: str) -> dict[str, Any]:
        strategy = await self.get_strategy(strategy_id)
        if strategy is None:
            raise ValueError("strategy was not found")
        if strategy["state"] != "ACTIVE":
            return strategy
        factor = await self._read_factor_revision_artifact(strategy["factor_id"],strategy["factor_revision"])
        if factor is None:
            raise ValueError("strategy factor revision artifact is unavailable")
        self._require_legacy_evaluator(factor)
        snapshot = await self._snapshots.create(
            SnapshotRequest(
                provider_id=strategy["provider_id"], instrument_id=strategy["instrument_id"],
                timeframe=CanonicalTimeframe(strategy["timeframe"]), min_bars=40, max_bars=500,
            ), idempotency_key=f"strategy-evaluate:{strategy_id}:{strategy['revision']}:{new_uuid7()}",
        )
        bars = await self._read_parquet_rows(snapshot["parquet_artifact_id"])
        calculated = deterministic_run_from_snapshot(
            run_id=new_uuid7(),
            provider_id=strategy["provider_id"], instrument_id=strategy["instrument_id"],
            timeframe=CanonicalTimeframe(strategy["timeframe"]), snapshot_id=snapshot["snapshot_id"],
            snapshot_hash=snapshot["snapshot_hash"], created_at=snapshot["created_at"], bars=bars,
        )
        candidate = next((item for item in calculated["candidates"] if item["formula"] == factor["formula"]), None)
        if candidate is None:
            raise ValueError("strategy factor formula is unavailable in the deterministic runtime")
        positions = positions_for_strategy(candidate["positions"], strategy["entry_rules"], strategy["exit_rules"], strategy["risk_rules"])
        latest_bar = bars[-1]
        signal_open_time = datetime.fromisoformat(str(latest_bar["open_time"]))
        signal = strategy_signal(
            strategy_id=strategy_id, strategy_revision=int(strategy["revision"]), factor_id=strategy["factor_id"],
            provider_id=strategy["provider_id"], instrument_id=strategy["instrument_id"], asset_class=strategy["asset_class"],
            timeframe=strategy["timeframe"], snapshot_id=snapshot["snapshot_id"], snapshot_hash=snapshot["snapshot_hash"],
            open_time=str(latest_bar["open_time"]), bar_revision=int(latest_bar["revision"]), target_exposure=positions[-1],
            risk_rules=strategy["risk_rules"],
        )
        signal["signal_id"] = new_uuid7()
        signal_hash = self._hash_json(signal)
        pool = await self._get_pool()
        existing = await pool.fetchval(
            """
            select signal_artifact_id from strategy.strategy_signal_runs
             where strategy_id = $1::uuid and strategy_revision = $2 and instrument_id = $3 and timeframe = $4
               and open_time = $5::timestamptz and bar_revision = $6
            """,
            strategy_id, strategy["revision"], strategy["instrument_id"], strategy["timeframe"], signal_open_time, latest_bar["revision"],
        )
        if existing is not None:
            await pool.execute("update strategy.strategies set last_evaluated_at = now() where strategy_id = $1::uuid", strategy_id)
            return (await self.get_strategy(strategy_id)) or strategy
        artifact = await self._store_json_artifact("strategy_signal", signal["signal_id"], "signal", signal)
        async with pool.acquire() as connection:
            async with connection.transaction():
                inserted = await connection.execute(
                    """
                    insert into strategy.strategy_signal_runs (
                        signal_run_id, event_id, strategy_id, strategy_revision, instrument_id, timeframe, open_time,
                        bar_revision, snapshot_id, signal_artifact_id, signal_hash, state, generated_at
                    ) values ($1::uuid, $2::uuid, $3::uuid, $4, $5, $6, $7::timestamptz, $8, $9::uuid, $10::uuid, $11, 'SUCCEEDED', now())
                    on conflict (strategy_id, strategy_revision, instrument_id, timeframe, open_time, bar_revision) do nothing
                    """,
                    signal["signal_id"], new_uuid7(), strategy_id, strategy["revision"], strategy["instrument_id"],
                    strategy["timeframe"], signal_open_time, latest_bar["revision"], snapshot["snapshot_id"],
                    artifact.artifact_id, signal_hash,
                )
                if inserted == "INSERT 0 1":
                    await connection.execute(
                        "update strategy.strategies set last_evaluated_at = now(), last_signal_at = now(), updated_at = now() where strategy_id = $1::uuid",
                        strategy_id,
                    )
                    event = EventEnvelope.create(
                        "strategy.signal.created.v1", {"strategy_id": strategy_id, "signal_id": signal["signal_id"], "snapshot_id": snapshot["snapshot_id"]},
                        dedup_key=signal_hash, tenant_id=LOCAL_TENANT_ID,
                    )
                    await self._outbox.append(event, aggregate_type="strategy_signal", aggregate_id=signal["signal_id"], connection=connection)
                else:
                    await connection.execute(
                        "update strategy.strategies set last_evaluated_at = now() where strategy_id = $1::uuid",
                        strategy_id,
                    )
        return (await self.get_strategy(strategy_id)) or strategy

    async def evaluate_active_strategies(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            "select strategy_id from strategy.strategies where tenant_id = $1::uuid and state = 'ACTIVE' order by updated_at asc",
            LOCAL_TENANT_ID,
        )
        results: list[dict[str, Any]] = []
        for row in rows:
            try:
                results.append(await self.evaluate_strategy(str(row["strategy_id"])))
            except (ResearchDataPendingError, ValueError):
                value = await self.get_strategy(str(row["strategy_id"]))
                if value is not None:
                    results.append(value)
        return results

    async def create_backtest(
        self, mode: str, resource_id: str, initial_cash: float, initial_position: float
    ) -> dict[str, Any]:
        strategy: dict[str, Any] | None = None
        if mode == "strategy":
            strategy = await self.get_strategy(resource_id)
            factor_id = strategy["factor_id"] if strategy else None
        else:
            factor_id = resource_id
        factor = (await self._read_factor_revision_artifact(factor_id,strategy["factor_revision"]) if strategy
                  else await self._read_json_artifact("factor",factor_id,"result")) if factor_id else None
        if factor is None:
            raise ValueError("未找到可回测的因子或策略版本")
        await self._snapshots.authorize(factor["snapshot_id"], DataUse.BACKTEST)
        strategy_positions = positions_for_strategy(
            list(factor["positions"]), strategy["entry_rules"], strategy["exit_rules"], strategy["risk_rules"],
        ) if strategy else None
        replay = await self._replay_backtest(factor, initial_cash, initial_position, strategy_positions)
        backtest_run_id = new_uuid7()
        result = {
            "run_id": backtest_run_id,
            "engine_version":"legacy-zero-cost-backtest-v1","validation_origin":"LEGACY","independent_test":False,
            "mode": mode,
            "resource_id": resource_id,
            "state": "COMPLETED",
            "factor_id": factor_id,
            "strategy_revision": strategy["revision"] if strategy else None,
            "factor_revision":factor["revision"],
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
                    ) values ($1::uuid, $2::uuid, $3, $4, $5::uuid, $6, $7::uuid, $8::uuid, 1,
                              'deterministic_ohlc_v2', 'SUCCEEDED', $9::jsonb, now(), now())
                    """,
                    backtest_run_id,
                    LOCAL_TENANT_ID,
                    backtest_run_id,
                    "STRATEGY" if mode == "strategy" else "FACTOR",
                    resource_id,
                    strategy["revision"] if strategy else 1,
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
        await self._artifact_io.close()
        await self._outbox.close()
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _persist_factor_run(self, value: dict[str, Any], *, idempotency_key: str) -> dict[str, Any]:
        run_output = dict(value)
        candidates = await self._prepare_factor_candidates(value["candidates"])
        candidates = [{**item,"state":"DRAFT","validation_origin":"LEGACY","validation_state":"NOT_RUN","can_publish":False}
                      for item in candidates]
        factor_artifacts: dict[str, StoredArtifact] = {}
        for candidate in candidates:
            factor_artifacts[candidate["factor_id"]] = await self._store_factor_result_artifact(candidate)
        run_output["candidates"] = candidates
        await self._store_json_artifact("factor_run", value["run_id"], "result", run_output)
        await self._repository.persist_factor_run(value, candidates, factor_artifacts, idempotency_key=idempotency_key)
        return run_output

    async def _prepare_factor_candidates(self, candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return await self._repository.prepare_factor_candidates(candidates)

    async def _store_factor_result_artifact(self, candidate: dict[str, Any]) -> StoredArtifact:
        """Store an immutable revision artifact and keep the factor link at latest."""
        artifact = await self._store_json_artifact("factor", candidate["factor_id"], "result", candidate)
        await self._link_artifact(
            "factor_revision", f"{candidate['factor_id']}:{candidate['revision']}", "result", artifact.artifact_id
        )
        return artifact

    async def _strategy_market_context(self, factor_id: str, factor_revision: int) -> dict[str, Any]:
        row = await self._repository.factor_market_context(factor_id, factor_revision)
        if row is None:
            raise ValueError("factor revision does not have a READY market snapshot")
        await self._snapshots.authorize(str(row["snapshot_id"]), DataUse.FACTOR)
        return {key: str(row[key]) if key in {"snapshot_id", "data_profile_id"} else row[key] for key in row.keys()}

    async def _ensure_backtest_profile(self, connection: Any) -> str:
        return await self._repository.ensure_backtest_profile(connection)

    async def _store_parquet_artifact(
        self, aggregate_type: str, aggregate_id: str, role: str, rows: tuple[dict[str, Any], ...]
    ) -> StoredArtifact:
        return await self._artifact_io.store_parquet(aggregate_type, aggregate_id, role, rows)

    async def _store_json_artifact(
        self, aggregate_type: str, aggregate_id: str, role: str, payload: dict[str, Any]
    ) -> StoredArtifact:
        return await self._artifact_io.store_json(aggregate_type, aggregate_id, role, payload)

    async def _store_artifact(
        self, aggregate_type: str, aggregate_id: str, role: str, content: bytes, content_type: str
    ) -> StoredArtifact:
        return await self._artifact_io.store(aggregate_type, aggregate_id, role, content, content_type)

    async def _link_artifact(self, aggregate_type: str, aggregate_id: str, role: str, artifact_id: str) -> None:
        await self._artifact_io.link(aggregate_type, aggregate_id, role, artifact_id)

    async def _read_json_artifact(
        self, aggregate_type: str, aggregate_id: str | None, role: str
    ) -> dict[str, Any] | None:
        return await self._artifact_io.read_json(aggregate_type, aggregate_id, role)

    async def _read_factor_revision_artifact(self, factor_id: str, revision: int) -> dict[str, Any] | None:
        value = await self._read_json_artifact("factor_revision", f"{factor_id}:{revision}", "result")
        if value is None:
            value=await self._read_json_artifact("factor",factor_id,"result")
        return value if value is not None and value.get("factor_id")==factor_id and value.get("revision")==revision else None

    @staticmethod
    def _require_legacy_evaluator(factor):
        if factor.get("engine_id")!="deterministic_baseline_v1":
            raise ValueError("legacy baseline cannot re-evaluate a different factor engine; retain its original report")

    async def _read_parquet_rows(self, artifact_id: str) -> tuple[dict[str, Any], ...]:
        return await self._artifact_io.read_parquet(artifact_id)

    async def _replay_backtest(
        self,
        factor: dict[str, Any],
        initial_cash: float,
        initial_position: float,
        positions: list[float] | None = None,
    ) -> dict[str, Any]:
        artifact_id = await self._repository.ready_snapshot_artifact(factor["snapshot_id"])
        if artifact_id is None:
            raise ValueError("backtest requires a READY dataset snapshot")
        bars = await self._read_parquet_rows(str(artifact_id))
        return replay_ohlc_backtest(
            bars=bars,
            positions=positions if positions is not None else list(factor["positions"]),
            initial_cash=initial_cash,
            initial_position=initial_position,
        )

    async def _existing_factor_run(self, idempotency_key: str) -> dict[str, Any] | None:
        run_id = await self._repository.existing_run_id(idempotency_key)
        return await self.get_run(str(run_id)) if run_id is not None else None

    async def _factor_is_published(self, factor_id: str, revision: int | None = None) -> bool:
        return await self._repository.factor_is_published(factor_id, revision)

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
    def _json_object(value: Any) -> dict[str, Any]:
        """Accept asyncpg JSONB strings as well as already-decoded mappings."""
        decoded = json.loads(value) if isinstance(value, str) else value
        if not isinstance(decoded, dict):
            raise ValueError("strategy rule payload must be a JSON object")
        return dict(decoded)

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
