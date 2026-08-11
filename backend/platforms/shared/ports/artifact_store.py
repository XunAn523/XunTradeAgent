from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class StoredArtifact:
    artifact_id: str
    tenant_id: str
    kind: str
    uri: str
    content_type: str
    byte_size: int
    sha256: str
    schema_fingerprint: str | None
    retention_class: str


class ArtifactStore(Protocol):
    async def put_immutable(
        self,
        content: bytes,
        *,
        tenant_id: str,
        artifact_id: str,
        kind: str,
        content_type: str,
        retention_class: str,
        schema_fingerprint: str | None = None,
    ) -> StoredArtifact: ...

    async def open_verified(self, artifact: StoredArtifact) -> bytes: ...
