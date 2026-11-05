import pytest

from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.shared.kernel.ids import new_uuid7


async def test_content_addressed_artifact_roundtrip_with_unicode_and_spaces(tmp_path):
    store = FilesystemArtifactStore(tmp_path / "研究 产物")
    content = b"immutable-research-input"
    artifact = await store.put_immutable(content, tenant_id=new_uuid7(), artifact_id=new_uuid7(),
        kind="test", content_type="application/octet-stream", retention_class="test")
    assert await store.open_verified(artifact) == content
