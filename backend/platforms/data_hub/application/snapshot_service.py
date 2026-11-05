"""Immutable, replayable market dataset snapshots.

This service is the only bridge from mutable market facts to research inputs.
It prefers the closed-bar authority (ClickHouse) and degrades to the existing
provider/cache query path only when a local fact-store projection is not yet
available.  Either path produces the same canonical Parquet + manifest
contract and registers it before a Factor, Backtest, or Agent run can use it.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from platforms.data_hub.application.query_bars import MarketQueryService
from platforms.data_hub.domain.market_query import BarQuery, CachePolicy
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import CanonicalHistoryReader, HistoryRead
from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID, PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.ports.artifact_store import ArtifactStore, StoredArtifact


@dataclass(frozen=True, slots=True)
class SnapshotRequest:
    provider_id: str
    instrument_id: str
    timeframe: CanonicalTimeframe
    min_bars: int = 500
    max_bars: int = 50_000
    start_at: datetime | None = None
    end_at: datetime | None = None

    def __post_init__(self) -> None:
        if not 1 <= self.min_bars <= self.max_bars <= 50_000:
            raise ValueError("snapshot bars must satisfy 1 <= min_bars <= max_bars <= 50000")


class DatasetSnapshotService:
    """Creates and reads the PG catalog for immutable canonical bar snapshots."""

    def __init__(
        self,
        *,
        database_url: str,
        artifact_store: ArtifactStore,
        query_bars: MarketQueryService,
        history_reader: CanonicalHistoryReader | None,
    ) -> None:
        self._database_url = database_url
        self._artifact_store = artifact_store
        self._query_bars = query_bars
        self._history_reader = history_reader
        self._artifacts = PostgresArtifactRepository(database_url)
        self._outbox = PostgresOutboxRepository(database_url)
        self._pool: Any | None = None
        self._guard = asyncio.Lock()

    async def create(self, request: SnapshotRequest, *, idempotency_key: str) -> dict[str, Any]:
        request_hash = hashlib.sha256(
            json.dumps(
                {
                    "provider_id": request.provider_id, "instrument_id": request.instrument_id,
                    "timeframe": request.timeframe.value, "min_bars": request.min_bars,
                    "max_bars": request.max_bars,
                    "start_at": request.start_at.isoformat() if request.start_at else None,
                    "end_at": request.end_at.isoformat() if request.end_at else None,
                }, sort_keys=True, separators=(",", ":")
            ).encode("utf-8")
        ).hexdigest()
        previous = await self._find_idempotency(idempotency_key, request_hash)
        if previous is not None:
            return previous
        history = await self._load_history(request)
        if len(history.bars) < request.min_bars:
            raise ValueError(
                f"insufficient closed bars for snapshot: required {request.min_bars}, got {len(history.bars)}"
            )
        rows = [bar.to_dict() for bar in history.bars]
        snapshot_hash = self._snapshot_hash(rows)
        existing = await self._find_existing(snapshot_hash)
        if existing is not None:
            return existing

        snapshot_id = new_uuid7()
        first_open_at = datetime.fromisoformat(str(rows[0]["open_time"]))
        last_open_at = datetime.fromisoformat(str(rows[-1]["open_time"]))
        last_close_at = datetime.fromisoformat(str(rows[-1]["close_time"]))
        manifest = self._manifest(request, rows, history, snapshot_hash)
        bars_artifact = await self._store_parquet(snapshot_id, rows)
        manifest_artifact = await self._store_json(snapshot_id, "manifest", manifest)
        quality_artifact = await self._store_json(
            snapshot_id,
            "quality",
            {"quality_summary": history.quality_summary, "high_watermark": history.high_watermark},
        )
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await self._ensure_data_profile(connection, request)
                batch_id = new_uuid7()
                await connection.execute(
                    """
                    insert into market.ingestion_batches (
                        batch_id, provider_id, external_batch_key, state, schema_version, record_count,
                        started_at, completed_at
                    ) values ($1::uuid, $2, $3, 'SUCCEEDED', 'canonical-bar-v1', $4, now(), now())
                    on conflict (provider_id, external_batch_key) do nothing
                    """,
                    batch_id, request.provider_id, f"snapshot:{snapshot_hash}", len(rows),
                )
                await connection.execute(
                    """
                    insert into market.dataset_snapshots (
                        snapshot_id, tenant_id, data_profile_id, snapshot_hash, start_at, end_at, bar_count,
                        high_watermark, parquet_artifact_id, quality_report_artifact_id, state
                    ) values ($1::uuid, $2::uuid, $3::uuid, $4, $5::timestamptz, $6::timestamptz, $7,
                              $8::jsonb, $9::uuid, $10::uuid, 'READY')
                    on conflict (snapshot_hash) do nothing
                    """,
                    snapshot_id, LOCAL_TENANT_ID, profile_id, snapshot_hash,
                    first_open_at, last_close_at, len(rows),
                    json.dumps(history.high_watermark), bars_artifact.artifact_id, quality_artifact.artifact_id,
                )
                created_id = await connection.fetchval(
                    "select snapshot_id from market.dataset_snapshots where snapshot_hash = $1", snapshot_hash
                )
                if str(created_id) != snapshot_id:
                    return await self._descriptor(str(created_id))
                await connection.execute(
                    """
                    insert into market.dataset_snapshot_members (
                        snapshot_id, instrument_id, timeframe, first_open_time, last_open_time, bar_count, revision_boundary
                    ) values ($1::uuid, $2, $3, $4::timestamptz, $5::timestamptz, $6, $7::jsonb)
                    """,
                    snapshot_id, request.instrument_id, request.timeframe.value,
                    first_open_at, last_open_at, len(rows),
                    json.dumps({"high_watermark": history.high_watermark}),
                )
                quality_status = "AVAILABLE" if len(history.quality_summary) == 1 else "MIXED"
                await connection.execute(
                    """
                    insert into market.data_quality_reports (
                        report_id, batch_id, instrument_id, timeframe, quality_status, report_artifact_id
                    ) values ($1::uuid, $2::uuid, $3, $4, $5, $6::uuid)
                    """,
                    new_uuid7(), batch_id, request.instrument_id, request.timeframe.value,
                    quality_status, quality_artifact.artifact_id,
                )
                for role, artifact in (("bars", bars_artifact), ("manifest", manifest_artifact), ("quality", quality_artifact)):
                    await connection.execute(
                        """
                        insert into core.artifact_links (tenant_id, aggregate_type, aggregate_id, role, artifact_id)
                        values ($1::uuid, 'dataset_snapshot', $2, $3, $4::uuid)
                        on conflict (tenant_id, aggregate_type, aggregate_id, role) do update
                            set artifact_id = excluded.artifact_id, created_at = now()
                        """,
                        LOCAL_TENANT_ID, snapshot_id, role, artifact.artifact_id,
                    )
                event = EventEnvelope.create(
                    "market.snapshot.created.v1",
                    {"snapshot_id": snapshot_id, "snapshot_hash": snapshot_hash, "bar_count": len(rows)},
                    dedup_key=snapshot_hash,
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="dataset_snapshot", aggregate_id=snapshot_id, connection=connection
                )
                await connection.execute(
                    """
                    insert into core.idempotency_keys (
                        tenant_id, scope, idempotency_key, request_hash, resource_type, resource_id, expires_at
                    ) values ($1::uuid, 'market.snapshot.create', $2, $3, 'dataset_snapshot', $4, now() + interval '7 days')
                    on conflict (tenant_id, scope, idempotency_key) do nothing
                    """,
                    LOCAL_TENANT_ID, idempotency_key, request_hash, snapshot_id,
                )
        return await self._descriptor(snapshot_id)

    async def get(self, snapshot_id: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        exists = await pool.fetchval(
            "select 1 from market.dataset_snapshots where snapshot_id = $1::uuid and state = 'READY'", snapshot_id
        )
        return await self._descriptor(snapshot_id) if exists else None

    async def retire(self, snapshot_id: str, *, reason: str) -> dict[str, Any]:
        """Retire an immutable snapshot from new research without deleting facts.

        A bad projection or an expired data right must be handled as a visible
        lifecycle transition.  The Parquet object and its metadata are retained
        for audit; new Factor, Backtest and Agent requests can no longer resolve
        the retired snapshot through :meth:`get`.
        """
        clean_reason = reason.strip()
        if not clean_reason:
            raise ValueError("snapshot retirement reason is required")
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                row = await connection.fetchrow(
                    "select state from market.dataset_snapshots where snapshot_id = $1::uuid for update",
                    snapshot_id,
                )
                if row is None:
                    raise ValueError("snapshot was not persisted")
                if row["state"] == "RETIRED":
                    return await self._descriptor(snapshot_id)
                if row["state"] != "READY":
                    raise ValueError(f"snapshot in state {row['state']} cannot be retired")
                used = await connection.fetchval(
                    """
                    select exists (
                        select 1 from factor.factor_runs where dataset_snapshot_id = $1::uuid
                        union all
                        select 1 from backtest.backtest_runs where dataset_snapshot_id = $1::uuid
                    )
                    """,
                    snapshot_id,
                )
                if used:
                    raise ValueError("snapshot is referenced by a research run and cannot be retired")
                await connection.execute(
                    "update market.dataset_snapshots set state = 'RETIRED' where snapshot_id = $1::uuid",
                    snapshot_id,
                )
                event = EventEnvelope.create(
                    "market.snapshot.retired.v1",
                    {"snapshot_id": snapshot_id, "reason": clean_reason},
                    dedup_key=f"{snapshot_id}:retired",
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="dataset_snapshot", aggregate_id=snapshot_id, connection=connection
                )
        return await self._descriptor(snapshot_id)

    async def _load_history(self, request: SnapshotRequest) -> HistoryRead:
        if self._history_reader is not None:
            try:
                history = await self._history_reader.read_closed_bars(
                    provider_id=request.provider_id,
                    instrument_id=request.instrument_id,
                    timeframe=request.timeframe.value,
                    limit=request.max_bars,
                    start_at=request.start_at,
                    end_at=request.end_at,
                )
                self._validate_history(request, history.bars)
                if len(history.bars) >= request.min_bars:
                    return history
            except Exception:
                # The fact store is a preferred read authority, not a reason to
                # silently fabricate a snapshot.  The provider fallback below is
                # still canonicalized by the data hub and follows the request's
                # explicit bounded max_bars contract.
                pass
        result = await self._query_bars.execute(
            BarQuery(
                provider_id=request.provider_id,
                instrument_id=request.instrument_id,
                timeframe=request.timeframe,
                # The provider fallback follows the snapshot's own bounded
                # max_bars contract; it must not silently collapse a complete
                # source history request back to the former 500-row chart cap.
                limit=request.max_bars,
                include_forming=False,
                cache_policy=CachePolicy.CACHE_FIRST,
            )
        )
        bars = tuple(sorted((
            bar for bar in result.bars if bar.is_closed
            and (request.start_at is None or bar.open_time >= request.start_at)
            and (request.end_at is None or bar.open_time <= request.end_at)
        ), key=lambda bar: bar.open_time))[-request.max_bars:]
        self._validate_history(request, bars)
        return HistoryRead(
            bars=bars,
            high_watermark={bar.open_time.isoformat(): bar.revision for bar in bars},
            quality_summary={"PROVIDER_FALLBACK": len(bars)},
        )

    @staticmethod
    def _validate_history(request: SnapshotRequest, bars: tuple) -> None:
        previous = None
        for bar in bars:
            if (bar.source.provider_id != request.provider_id
                    or bar.instrument_id != request.instrument_id
                    or bar.timeframe != request.timeframe or not bar.is_closed):
                raise ValueError("historical bars do not match the requested source and scope")
            if ((previous is not None and bar.open_time <= previous)
                    or (request.start_at is not None and bar.open_time < request.start_at)
                    or (request.end_at is not None and bar.open_time > request.end_at)):
                raise ValueError("historical bars violate ordering or requested bounds")
            previous = bar.open_time

    async def _ensure_data_profile(self, connection: Any, request: SnapshotRequest) -> str:
        asset_class = request.instrument_id.split(":", 1)[0]
        await connection.execute(
            """
            insert into market.provider_definitions (provider_id, source_kind, quality_tier)
            values ($1, 'PUBLIC', 'DISPLAY_ONLY') on conflict (provider_id) do nothing
            """,
            request.provider_id,
        )
        value = await connection.fetchval(
            """
            select data_profile_id from market.data_profiles
             where provider_id = $1 and asset_class = $2 and effective_to is null
             order by effective_from desc limit 1
            """,
            request.provider_id, asset_class,
        )
        if value is not None:
            return str(value)
        profile_id = new_uuid7()
        await connection.execute(
            """
            insert into market.data_profiles (
                data_profile_id, provider_id, asset_class, profile_version, quality_tier,
                allow_research, allow_paper, allow_order_intent, effective_from
            ) values ($1::uuid, $2, $3, 'v1', 'DISPLAY_ONLY', true, false, false, now())
            """,
            profile_id, request.provider_id, asset_class,
        )
        return profile_id

    async def _store_parquet(self, snapshot_id: str, rows: list[dict[str, Any]]) -> StoredArtifact:
        import pyarrow as pa
        import pyarrow.parquet as pq

        buffer = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows), buffer, compression="zstd")
        return await self._store(snapshot_id, "bars", buffer.getvalue(), "application/x-parquet")

    async def _store_json(self, snapshot_id: str, role: str, value: dict[str, Any]) -> StoredArtifact:
        raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return await self._store(snapshot_id, role, raw, "application/json")

    async def _store(self, snapshot_id: str, role: str, content: bytes, content_type: str) -> StoredArtifact:
        artifact = await self._artifact_store.put_immutable(
            content,
            tenant_id=LOCAL_TENANT_ID,
            artifact_id=new_uuid7(),
            kind=f"dataset_snapshot.{role}",
            content_type=content_type,
            retention_class="research-audit",
        )
        return await self._artifacts.register(
            artifact, metadata={"snapshot_id": snapshot_id, "role": role}
        )

    async def _find_existing(self, snapshot_hash: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        value = await pool.fetchval(
            "select snapshot_id from market.dataset_snapshots where snapshot_hash = $1 and state = 'READY'", snapshot_hash
        )
        return await self._descriptor(str(value)) if value is not None else None

    async def _find_idempotency(self, idempotency_key: str, request_hash: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select request_hash, resource_id from core.idempotency_keys
             where tenant_id = $1::uuid and scope = 'market.snapshot.create' and idempotency_key = $2
            """,
            LOCAL_TENANT_ID, idempotency_key,
        )
        if row is None:
            return None
        if row["request_hash"] != request_hash:
            raise ValueError("Idempotency-Key was already used for a different snapshot request")
        return await self._descriptor(row["resource_id"])

    async def _descriptor(self, snapshot_id: str) -> dict[str, Any]:
        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select snapshot_id, snapshot_hash, start_at, end_at, bar_count, high_watermark,
                   parquet_artifact_id, quality_report_artifact_id, state, created_at
              from market.dataset_snapshots where snapshot_id = $1::uuid
            """,
            snapshot_id,
        )
        if row is None:
            raise ValueError("snapshot was not persisted")
        high_watermark = (
            dict(row["high_watermark"])
            if isinstance(row["high_watermark"], dict)
            else json.loads(row["high_watermark"])
        )
        return {
            "snapshot_id": str(row["snapshot_id"]), "snapshot_hash": row["snapshot_hash"],
            "start_at": row["start_at"].isoformat(), "end_at": row["end_at"].isoformat(),
            "bar_count": row["bar_count"], "high_watermark": high_watermark,
            "parquet_artifact_id": str(row["parquet_artifact_id"]),
            "quality_report_artifact_id": str(row["quality_report_artifact_id"])
            if row["quality_report_artifact_id"] else None,
            "state": row["state"], "created_at": row["created_at"].isoformat(),
        }

    @staticmethod
    def _snapshot_hash(rows: list[dict[str, Any]]) -> str:
        canonical = json.dumps(rows, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    @staticmethod
    def _manifest(
        request: SnapshotRequest, rows: list[dict[str, Any]], history: HistoryRead, snapshot_hash: str
    ) -> dict[str, Any]:
        first, last = rows[0], rows[-1]
        return {
            "schema_version": 1,
            "snapshot_hash": snapshot_hash,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "timezone": "UTC",
            "ordering": "open_time ASC",
            "provider_id": request.provider_id,
            "instrument_id": request.instrument_id,
            "timeframe": request.timeframe.value,
            "bar_count": len(rows),
            "first_open_time": first["open_time"],
            "last_open_time": last["open_time"],
            "high_watermark": history.high_watermark,
            "quality_summary": history.quality_summary,
            "canonical_schema": sorted(first.keys()),
        }

    async def close(self) -> None:
        await self._artifacts.close()
        await self._outbox.close()
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._guard:
            if self._pool is None:
                import asyncpg

                self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=3)
        return self._pool
