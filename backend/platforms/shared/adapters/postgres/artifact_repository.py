from __future__ import annotations

import asyncio
import json
from datetime import datetime
from typing import Any

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.ports.artifact_store import StoredArtifact


class PostgresArtifactRepository:
    """Metadata authority for immutable object-store content."""

    def __init__(self, database_url: str, tenant_id: str = LOCAL_TENANT_ID) -> None:
        self._database_url = database_url
        self._tenant_id = tenant_id
        self._pool: Any | None = None
        self._guard = asyncio.Lock()

    async def register(
        self,
        artifact: StoredArtifact,
        *,
        metadata: dict[str, Any] | None = None,
        retention_until: datetime | None = None,
        connection: Any | None = None,
    ) -> StoredArtifact:
        executor = connection or await self._get_pool()
        row = await executor.fetchrow(
            """
            insert into core.artifacts (
                artifact_id, tenant_id, kind, uri, content_type, byte_size, sha256,
                schema_fingerprint, state, retention_class, retention_until, metadata
            ) values ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8, 'READY', $9, $10, $11::jsonb)
            on conflict (tenant_id, sha256) do update set
                metadata = core.artifacts.metadata || excluded.metadata
            returning artifact_id, tenant_id, kind, uri, content_type, byte_size, sha256,
                      schema_fingerprint, retention_class
            """,
            artifact.artifact_id,
            artifact.tenant_id,
            artifact.kind,
            artifact.uri,
            artifact.content_type,
            artifact.byte_size,
            artifact.sha256,
            artifact.schema_fingerprint,
            artifact.retention_class,
            retention_until,
            json.dumps(metadata or {}),
        )
        return StoredArtifact(
            artifact_id=str(row["artifact_id"]),
            tenant_id=str(row["tenant_id"]),
            kind=row["kind"],
            uri=row["uri"],
            content_type=row["content_type"],
            byte_size=row["byte_size"],
            sha256=row["sha256"],
            schema_fingerprint=row["schema_fingerprint"],
            retention_class=row["retention_class"],
        )

    async def find(self, artifact_id: str) -> StoredArtifact | None:
        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select artifact_id, tenant_id, kind, uri, content_type, byte_size, sha256,
                   schema_fingerprint, retention_class
              from core.artifacts
             where artifact_id = $1::uuid and state = 'READY'
            """,
            artifact_id,
        )
        if row is None:
            return None
        return StoredArtifact(
            artifact_id=str(row["artifact_id"]),
            tenant_id=str(row["tenant_id"]),
            kind=row["kind"],
            uri=row["uri"],
            content_type=row["content_type"],
            byte_size=row["byte_size"],
            sha256=row["sha256"],
            schema_fingerprint=row["schema_fingerprint"],
            retention_class=row["retention_class"],
        )

    async def close(self) -> None:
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
