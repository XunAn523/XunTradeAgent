"""Actual metadata, links and immutable bytes through the legacy adapter."""
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname
from uuid import uuid4

import asyncpg
import pytest

from platforms.factor_hub.adapters.legacy_research_artifacts import LegacyResearchArtifacts
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.shared.kernel.errors import AgentSnapshotHashMismatchError


@pytest.mark.integration
async def test_verified_legacy_links_roundtrip_restart_and_reject_corruption(fresh_database_url, tmp_path):
    pool = await asyncpg.create_pool(fresh_database_url, min_size=1, max_size=2)
    store = FilesystemArtifactStore(tmp_path / '旧研究 产物')
    async def get_pool(): return pool
    adapter = LegacyResearchArtifacts(fresh_database_url, store, get_pool)
    try:
        payload = {'formula': 'EMA_SPREAD(CLOSE, 6, 20)', 'revision': 1, 'validation_origin': 'LEGACY',
            'coefficients': [.1, None, -.2], 'message': '旧报告完整保留'}
        artifact = await adapter.store_json('factor_revision', 'legacy:1', 'result', payload)
        assert await adapter.read_json('factor_revision', 'legacy:1', 'result') == payload
        assert await adapter.read_json_id(artifact.artifact_id) == payload
        repeated = await adapter.store_json('factor_revision', 'legacy:1', 'result', payload)
        assert repeated.artifact_id == artifact.artifact_id and repeated.sha256 == artifact.sha256
        assert await pool.fetchval("select count(*) from core.artifact_links where aggregate_type='factor_revision' and aggregate_id='legacy:1'") == 1
        rows = ({'open_time': '2026-01-02T01:30:00+00:00', 'open': '12.00', 'close': '12.01', 'revision': 1},)
        parquet = await adapter.store_parquet('dataset_snapshot', 'legacy-input', 'bars', rows)
        assert await adapter.read_parquet(parquet.artifact_id) == rows
        await adapter.close(); adapter = LegacyResearchArtifacts(fresh_database_url, store, get_pool)
        assert await adapter.read_json('factor_revision', 'legacy:1', 'result') == payload
        assert await adapter.read_parquet(parquet.artifact_id) == rows
        assert await adapter.read_json('factor_revision', None, 'result') is None
        assert await adapter.read_json('factor_revision', 'legacy:1', 'missing-role') is None
        assert await adapter.read_json_id(str(uuid4())) is None
        with pytest.raises(ValueError, match='unavailable'):
            await adapter.read_parquet(str(uuid4()))
        for stored, read in ((artifact, lambda: adapter.read_json('factor_revision', 'legacy:1', 'result')),
                (parquet, lambda: adapter.read_parquet(parquet.artifact_id))):
            target = Path(url2pathname(urlparse(stored.uri).path)).resolve()
            assert target.is_relative_to(tmp_path.resolve())
            original = target.read_bytes()
            try:
                target.write_bytes(b'controlled damaged artifact')
                with pytest.raises(AgentSnapshotHashMismatchError): await read()
            finally:
                target.write_bytes(original)
        await pool.execute("update core.artifacts set state='RETIRED' where artifact_id=$1::uuid", artifact.artifact_id)
        assert await adapter.read_json('factor_revision', 'legacy:1', 'result') is None
        await pool.execute("update core.artifacts set state='RETIRED' where artifact_id=$1::uuid", parquet.artifact_id)
        with pytest.raises(ValueError, match='unavailable'): await adapter.read_parquet(parquet.artifact_id)
    finally:
        await adapter.close(); await pool.close()
