"""Verified immutable artifacts and existing links for legacy research."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
import io
import json
from typing import Any

from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.ports.artifact_store import ArtifactStore, StoredArtifact


class LegacyResearchArtifacts:
    def __init__(self, database_url: str, store: ArtifactStore, get_pool: Callable[[], Awaitable[Any]]) -> None:
        self._store = store
        self._metadata = PostgresArtifactRepository(database_url)
        self._get_pool = get_pool

    async def close(self) -> None:
        await self._metadata.close()

    async def read_json_id(self, artifact_id: str) -> dict[str, Any] | None:
        artifact = await self._metadata.find(artifact_id)
        if artifact is None:
            return None
        return json.loads((await self._store.open_verified(artifact)).decode("utf-8"))

    async def store_parquet(
        self, aggregate_type: str, aggregate_id: str, role: str, rows: tuple[dict[str, Any], ...]
    ) -> StoredArtifact:
        import pyarrow as pa
        import pyarrow.parquet as pq

        buffer = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(list(rows)), buffer, compression="zstd")
        return await self.store(aggregate_type, aggregate_id, role, buffer.getvalue(), "application/x-parquet")

    async def store_json(
        self, aggregate_type: str, aggregate_id: str, role: str, payload: dict[str, Any]
    ) -> StoredArtifact:
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return await self.store(aggregate_type, aggregate_id, role, raw, "application/json")

    async def store(
        self, aggregate_type: str, aggregate_id: str, role: str, content: bytes, content_type: str
    ) -> StoredArtifact:
        artifact = await self._store.put_immutable(
            content,
            tenant_id=LOCAL_TENANT_ID,
            artifact_id=new_uuid7(),
            kind=f"{aggregate_type}.{role}",
            content_type=content_type,
            retention_class="research-audit",
        )
        artifact = await self._metadata.register(
            artifact,
            metadata={"aggregate_type": aggregate_type, "aggregate_id": aggregate_id, "role": role},
        )
        await self.link(aggregate_type, aggregate_id, role, artifact.artifact_id)
        return artifact

    async def link(self, aggregate_type: str, aggregate_id: str, role: str, artifact_id: str) -> None:
        pool = await self._get_pool()
        await pool.execute(
            """
            insert into core.artifact_links (tenant_id, aggregate_type, aggregate_id, role, artifact_id)
            values ($1::uuid, $2, $3, $4, $5::uuid)
            on conflict (tenant_id, aggregate_type, aggregate_id, role) do update
                set artifact_id = excluded.artifact_id, created_at = now()
            """,
            LOCAL_TENANT_ID, aggregate_type, aggregate_id, role, artifact_id,
        )

    async def read_json(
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
        return await self.read_json_id(str(artifact_id))

    async def read_parquet(self, artifact_id: str) -> tuple[dict[str, Any], ...]:
        """Read only an artifact registered in PG and verified by its SHA-256."""
        import pyarrow.parquet as pq

        artifact = await self._metadata.find(artifact_id)
        if artifact is None:
            raise ValueError("dataset snapshot Parquet artifact is unavailable")
        raw = await self._store.open_verified(artifact)
        rows = tuple(pq.read_table(io.BytesIO(raw)).to_pylist())
        if not rows:
            raise ValueError("dataset snapshot contains no bars")
        return rows

