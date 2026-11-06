from __future__ import annotations

import asyncio
import hashlib
import os
import tempfile
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

from platforms.shared.kernel.errors import AgentSnapshotHashMismatchError
from platforms.shared.ports.artifact_store import StoredArtifact
from platforms.shared.adapters.object_store.publication_lock import publication_lock


class FilesystemArtifactStore:
    """Persistent local development fallback with the same content-addressed layout as S3."""

    def __init__(self, root: Path) -> None:
        self._root = root.resolve()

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
    ) -> StoredArtifact:
        digest = hashlib.sha256(content).hexdigest()
        relative = Path(tenant_id) / "sha256" / digest[:2] / digest
        target = self._root / relative

        def write() -> None:
            target.parent.mkdir(parents=True, exist_ok=True)
            with publication_lock(target):
                if target.exists():
                    if hashlib.sha256(target.read_bytes()).hexdigest()!=digest:
                        raise AgentSnapshotHashMismatchError('Existing immutable artifact differs from its content address')
                    return
                descriptor,name=tempfile.mkstemp(prefix=target.name+'.',suffix='.tmp',dir=target.parent)
                temporary=Path(name)
                try:
                    with os.fdopen(descriptor,'wb') as stream:
                        stream.write(content);stream.flush();os.fsync(stream.fileno())
                    # Readers only see a complete file after atomic publication.
                    os.rename(temporary,target)
                finally:
                    temporary.unlink(missing_ok=True)

        await asyncio.to_thread(write)
        return StoredArtifact(
            artifact_id=artifact_id,
            tenant_id=tenant_id,
            kind=kind,
            uri=target.as_uri(),
            content_type=content_type,
            byte_size=len(content),
            sha256=digest,
            schema_fingerprint=schema_fingerprint,
            retention_class=retention_class,
        )

    async def open_verified(self, artifact: StoredArtifact) -> bytes:
        parsed = urlparse(artifact.uri)
        if parsed.scheme != "file" or parsed.netloc not in {"", "localhost"}:
            raise ValueError("filesystem artifact URI is invalid")
        path = Path(url2pathname(parsed.path))
        content = await asyncio.to_thread(path.read_bytes)
        if hashlib.sha256(content).hexdigest() != artifact.sha256:
            raise AgentSnapshotHashMismatchError("Artifact SHA-256 does not match registered metadata")
        return content
