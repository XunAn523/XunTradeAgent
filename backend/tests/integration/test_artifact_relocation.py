"""Real PG metadata and immutable filesystem relocation, including late rollback."""
import hashlib
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname
from uuid import uuid4

import asyncpg
import pytest

from scripts.relocate_artifacts import relocate, RelocationConflict
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID


async def objects(url, root):
    repository = PostgresArtifactRepository(url)
    store = FilesystemArtifactStore(root)
    values = []
    try:
        for raw in (b'controlled original content A', b'controlled original content B'):
            value = await store.put_immutable(raw, tenant_id=LOCAL_TENANT_ID, artifact_id=str(uuid4()),
                kind='relocation.test', content_type='application/json', retention_class='AUDIT')
            values.append(await repository.register(value))
    finally: await repository.close()
    connection = await asyncpg.connect(url)
    try:
        await connection.execute("update core.artifacts set uri='s3://controlled-old-store/'||sha256 where kind='relocation.test'")
    finally: await connection.close()
    return values


@pytest.mark.integration
async def test_dry_run_then_apply_preserves_rows_and_is_idempotent(fresh_database_url, tmp_path):
    source, target = tmp_path/'已验证备份', tmp_path/'当前产物'
    await objects(fresh_database_url, source)
    connection = await asyncpg.connect(fresh_database_url)
    try:
        before = [dict(row) for row in await connection.fetch('select * from core.artifacts order by artifact_id')]
        plan = await relocate(fresh_database_url, source, target)
        assert plan['state'] == 'PLAN' and plan['changed_locations'] == 2 and not target.exists()
        assert before == [dict(row) for row in await connection.fetch('select * from core.artifacts order by artifact_id')]
        applied = await relocate(fresh_database_url, source, target, apply=True)
        assert applied['state'] == 'APPLIED' and applied['changed_locations'] == 2
        after = [dict(row) for row in await connection.fetch('select * from core.artifacts order by artifact_id')]
        assert [{key: value for key, value in row.items() if key != 'uri'} for row in before] == [
            {key: value for key, value in row.items() if key != 'uri'} for row in after]
        for row in after:
            raw = Path(url2pathname(urlparse(row['uri']).path)).read_bytes()
            assert hashlib.sha256(raw).hexdigest() == row['sha256']
        again = await relocate(fresh_database_url, source, target, apply=True)
        assert again['changed_locations'] == 0 and again['unchanged_locations'] == 2
    finally: await connection.close()


@pytest.mark.integration
async def test_changed_backup_is_rejected_before_metadata_changes(fresh_database_url, tmp_path):
    source, target = tmp_path/'source', tmp_path/'target'
    values = await objects(fresh_database_url, source)
    path = source/LOCAL_TENANT_ID/'sha256'/values[0].sha256[:2]/values[0].sha256
    path.write_bytes(b'x'*path.stat().st_size)
    with pytest.raises(RelocationConflict, match='digest'):
        await relocate(fresh_database_url, source, target, apply=True)
    connection = await asyncpg.connect(fresh_database_url)
    try: assert await connection.fetchval("select count(*) from core.artifacts where uri like 's3:%'") == 2
    finally: await connection.close()


@pytest.mark.integration
async def test_late_metadata_error_rolls_back_all_locations(fresh_database_url, tmp_path):
    source, target = tmp_path/'source', tmp_path/'target'
    await objects(fresh_database_url, source)
    connection = await asyncpg.connect(fresh_database_url)
    try:
        identifier = await connection.fetchval('select max(artifact_id::text) from core.artifacts')
        await connection.execute("""create function core.fail_last_relocation() returns trigger language plpgsql as $$
            begin if new.artifact_id::text = TG_ARGV[0] then raise exception 'controlled late URI failure'; end if;
            return new; end $$""")
        await connection.execute("create trigger controlled_relocation_failure before update of uri on core.artifacts for each row execute function core.fail_last_relocation('"+identifier+"')")
        with pytest.raises(asyncpg.RaiseError, match='controlled late URI failure'):
            await relocate(fresh_database_url, source, target, apply=True)
        assert await connection.fetchval("select count(*) from core.artifacts where uri like 's3:%'") == 2
        await connection.execute('drop trigger controlled_relocation_failure on core.artifacts')
        assert (await relocate(fresh_database_url, source, target, apply=True))['changed_locations'] == 2
    finally: await connection.close()
