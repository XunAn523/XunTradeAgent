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
from platforms.data_hub.application.data_policy import resolve_profile, profile_proof
from platforms.data_hub.domain.data_use import DataUse, require_data_use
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

    async def create(self, request: SnapshotRequest, *, idempotency_key: str, frozen_history: HistoryRead | None = None,
                     allow_collection: bool = True) -> dict[str, Any]:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile = await resolve_profile(connection, request.provider_id, request.instrument_id.split(":", 1)[0])
        require_data_use(request.provider_id, DataUse.FACTOR, profile=profile)
        if profile["adjustment_policy"] != "RAW":
            raise ValueError("snapshot creation currently requires an explicit RAW adjustment profile")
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
            await self.authorize(previous["snapshot_id"], DataUse.FACTOR)
            return previous
        # Internal event-time composition can supply immutable seed + exact facts.
        # No HTTP request accepts this argument; source authorization and physical
        # snapshot validation remain identical to the normal history-reader path.
        history = frozen_history if frozen_history is not None else await self._load_history(request,allow_collection=allow_collection)
        self._validate_history(request,history.bars)
        if len(history.bars)>request.max_bars:
            raise ValueError('snapshot history exceeds its explicit bar budget')
        if len(history.bars) < request.min_bars:
            raise ValueError(
                f"insufficient closed bars for snapshot: required {request.min_bars}, got {len(history.bars)}"
            )
        rows = [bar.to_dict() for bar in history.bars]
        if ({bar.price_basis for bar in history.bars} != {profile["price_basis"]}
                or len({bar.price_currency for bar in history.bars}) != 1
                or len({bar.volume_unit for bar in history.bars}) != 1):
            raise ValueError("snapshot price basis and units must match a single canonical profile")
        provenance = self._provenance(request, rows, history, profile)
        calendar = await pool.fetchrow("""
            select spec.market_calendar_id, cal.version, cal.timezone, spec.spec_version
            from market.instrument_trading_specs spec join market.market_calendars cal
              on cal.calendar_id=spec.market_calendar_id
              and (spec.market_calendar_version is null or cal.version=spec.market_calendar_version)
            where spec.instrument_id=$1 and spec.effective_from <= now()
              and (spec.effective_to is null or spec.effective_to > now())
            order by spec.effective_from desc, cal.effective_from desc limit 1
        """, request.instrument_id)
        provenance["calendar"] = dict(calendar) if calendar else {"version": "UNKNOWN"}
        snapshot_hash = self._snapshot_hash(rows, provenance)
        existing = await self._find_existing(snapshot_hash)
        if existing is not None:
            await self.authorize(existing["snapshot_id"], DataUse.FACTOR)
            resource_id = await self._remember_idempotency(idempotency_key, request_hash, existing["snapshot_id"])
            return await self._descriptor(resource_id)

        snapshot_id = new_uuid7()
        first_open_at = datetime.fromisoformat(str(rows[0]["open_time"]))
        last_open_at = datetime.fromisoformat(str(rows[-1]["open_time"]))
        last_close_at = datetime.fromisoformat(str(rows[-1]["close_time"]))
        manifest = self._manifest(request, rows, history, snapshot_hash)
        manifest["schema_version"] = 2
        manifest["provenance"] = provenance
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
                profile_id = str(profile["data_profile_id"])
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
                        high_watermark, parquet_artifact_id, quality_report_artifact_id, state, provenance
                    ) values ($1::uuid, $2::uuid, $3::uuid, $4, $5::timestamptz, $6::timestamptz, $7,
                              $8::jsonb, $9::uuid, $10::uuid, 'READY', $11::jsonb)
                    on conflict (snapshot_hash) do nothing
                    """,
                    snapshot_id, LOCAL_TENANT_ID, profile_id, snapshot_hash,
                    first_open_at, last_close_at, len(rows),
                    json.dumps(history.high_watermark), bars_artifact.artifact_id, quality_artifact.artifact_id,
                    json.dumps(provenance),
                )
                created_id = await connection.fetchval(
                    "select snapshot_id from market.dataset_snapshots where snapshot_hash = $1", snapshot_hash
                )
                if str(created_id) != snapshot_id:
                    resource_id = await self._remember_idempotency(idempotency_key, request_hash, str(created_id), connection=connection)
                    return await self._descriptor(resource_id, connection=connection)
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
                resource_id = await self._remember_idempotency(idempotency_key, request_hash, snapshot_id, connection=connection)
        return await self._descriptor(resource_id)

    async def get(self, snapshot_id: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        exists = await pool.fetchval(
            "select 1 from market.dataset_snapshots where snapshot_id = $1::uuid", snapshot_id
        )
        return await self._descriptor(snapshot_id) if exists else None

    async def authorize(self, snapshot_id: str, use: DataUse) -> dict[str, Any]:
        descriptor = await self._descriptor(snapshot_id)
        if descriptor["state"] != "READY":
            raise ValueError("snapshot is not READY for new execution")
        proof = descriptor.get("provenance") or {}
        provider_id = proof.get("provider_id", "unknown")
        require_data_use(provider_id, use, frozen=proof.get("data_use", {}))
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile = await resolve_profile(connection, provider_id, proof.get("asset_class", "UNKNOWN"))
        require_data_use(provider_id, use, profile=profile, frozen=proof.get("data_use", {}))
        return descriptor

    async def read_quality_report(self, snapshot_id: str, use: DataUse) -> dict:
        snapshot = await self.authorize(snapshot_id, use)
        identifier = snapshot.get('quality_report_artifact_id')
        artifact = await self._artifacts.find(identifier) if identifier else None
        if artifact is None:
            raise ValueError('dataset quality artifact is unavailable')
        raw = await self._artifact_store.open_verified(artifact)
        if len(raw) > 2*1024*1024:
            raise ValueError('dataset quality artifact exceeds its bounded size')
        report = json.loads(raw)
        if (not isinstance(report, dict) or report.get('high_watermark') != snapshot['high_watermark']
                or not isinstance(report.get('quality_summary'), dict)):
            raise ValueError('dataset quality artifact scope differs from its snapshot')
        return report

    async def read_rows(self, snapshot_id: str, use: DataUse) -> tuple[dict, tuple[dict, ...]]:
        import pyarrow.parquet as pq
        snapshot = await self.authorize(snapshot_id, use)
        artifact = await self._artifacts.find(snapshot["parquet_artifact_id"])
        if artifact is None:
            raise ValueError("dataset snapshot artifact is unavailable")
        raw = await self._artifact_store.open_verified(artifact)
        rows = tuple(pq.read_table(io.BytesIO(raw)).to_pylist())
        if not rows:
            raise ValueError("dataset snapshot contains no bars")
        return snapshot, rows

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
                    return await self._descriptor(snapshot_id, connection=connection)
                if row["state"] != "READY":
                    raise ValueError(f"snapshot in state {row['state']} cannot be retired")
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

    async def _load_history(self, request: SnapshotRequest, *, allow_collection: bool = True) -> HistoryRead:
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
        if not allow_collection:
            raise ValueError('durable historical facts are not ready for the requested scope')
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
        quality: dict[str, int] = {}
        for bar in bars:
            quality[bar.quality_status.value] = quality.get(bar.quality_status.value, 0) + 1
        return HistoryRead(
            bars=bars,
            high_watermark={bar.open_time.isoformat(): bar.revision for bar in bars},
            quality_summary=quality,
            read_authority="PROVIDER_CACHE",
        )

    @staticmethod
    def _validate_history(request: SnapshotRequest, bars: tuple) -> None:
        previous = None
        for bar in bars:
            if (bar.source.provider_id != request.provider_id
                    or bar.instrument_id != request.instrument_id
                    or bar.timeframe != request.timeframe or not bar.is_closed):
                raise ValueError("historical bars do not match the requested source and scope")
            # v1 stored A-share lots under a SHARE label. Never repair frozen
            # rows in place or mix them with v2 when freezing a new study.
            if (request.provider_id == 'eastmoney_public' and bar.instrument_id.startswith('EQUITY:CN.')
                    and bar.source.transformer_version == 'eastmoney-kline-v1'
                    and bar.volume_unit == 'SHARE' and bar.volume is not None):
                raise ValueError('EASTMONEY_VOLUME_RECOLLECTION_REQUIRED')
            prices = [bar.open, bar.high, bar.low, bar.close]
            if (not all(value.is_finite() and value > 0 for value in prices)
                    or bar.low > min(bar.open, bar.close) or bar.high < max(bar.open, bar.close)
                    or bar.low > bar.high or type(bar.revision) is not int or bar.revision < 1
                    or bar.open_time.tzinfo is None or bar.close_time.tzinfo is None
                    or bar.close_time <= bar.open_time
                    or any(value is not None and (not value.is_finite() or value < 0) for value in (bar.volume, bar.turnover))):
                raise ValueError("historical bars contain invalid OHLC, units, revisions or timestamps")
            if ((previous is not None and bar.open_time <= previous)
                    or (request.start_at is not None and bar.open_time < request.start_at)
                    or (request.end_at is not None and bar.open_time > request.end_at)):
                raise ValueError("historical bars violate ordering or requested bounds")
            previous = bar.open_time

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

    async def _remember_idempotency(self, key: str, request_hash: str, resource_id: str, *, connection=None) -> str:
        executor = connection or await self._get_pool()
        row = await executor.fetchrow("""
            insert into core.idempotency_keys (
                tenant_id,scope,idempotency_key,request_hash,resource_type,resource_id,expires_at)
            values ($1::uuid,'market.snapshot.create',$2,$3,'dataset_snapshot',$4,now()+interval '7 days')
            on conflict (tenant_id,scope,idempotency_key) do update set idempotency_key=excluded.idempotency_key
            returning request_hash,resource_id
        """, LOCAL_TENANT_ID, key, request_hash, resource_id)
        if row["request_hash"] != request_hash:
            raise ValueError("Idempotency-Key was already used for a different snapshot request")
        return str(row["resource_id"])

    async def _descriptor(self, snapshot_id: str, *, connection=None) -> dict[str, Any]:
        executor = connection or await self._get_pool()
        row = await executor.fetchrow(
            """
            select snapshot_id, snapshot_hash, start_at, end_at, bar_count, high_watermark,
                   parquet_artifact_id, quality_report_artifact_id, state, created_at, provenance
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
        members=await executor.fetch("""select instrument_id,timeframe,bar_count from market.dataset_snapshot_members
            where snapshot_id=$1::uuid order by instrument_id,timeframe""",snapshot_id)
        return {
            "snapshot_id": str(row["snapshot_id"]), "snapshot_hash": row["snapshot_hash"],
            "start_at": row["start_at"].isoformat(), "end_at": row["end_at"].isoformat(),
            "bar_count": row["bar_count"], "high_watermark": high_watermark,
            "parquet_artifact_id": str(row["parquet_artifact_id"]),
            "quality_report_artifact_id": str(row["quality_report_artifact_id"])
            if row["quality_report_artifact_id"] else None,
            "state": row["state"], "created_at": row["created_at"].isoformat(),
            "provenance": (json.loads(row["provenance"]) if isinstance(row["provenance"], str) else row["provenance"]),
            "members": [dict(member) for member in members],
        }

    @staticmethod
    def _provenance(request: SnapshotRequest, rows: list[dict], history: HistoryRead, profile: dict) -> dict:
        return {
            "version": "snapshot-provenance-v2", "provider_id": request.provider_id,
            "asset_class": request.instrument_id.split(":", 1)[0],
            "data_use": profile_proof(profile), "timestamp_timezone": "UTC",
            "adjustment": profile["adjustment_policy"],
            "price_currency": sorted({str(row["price_currency"]) for row in rows}),
            "price_basis": sorted({str(row["price_basis"]) for row in rows}),
            "volume_unit": sorted({str(row["volume_unit"]) for row in rows}),
            "source_versions": [json.loads(value) for value in sorted({json.dumps(row["source"], sort_keys=True) for row in rows})],
            "revisions": history.high_watermark, "quality": history.quality_summary,
            "bars_sha256": hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
        }

    @staticmethod
    def _snapshot_hash(rows: list[dict[str, Any]], provenance: dict | None = None) -> str:
        canonical = json.dumps({"bars": rows, "provenance": provenance}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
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
            "read_authority": history.read_authority,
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
