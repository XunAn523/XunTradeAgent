"""Old source creates real receipts; current migrations preserve read-only rollback."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
from urllib.parse import urlparse

import asyncpg
import pytest

OLD_RELEASE = 'b54f575a91eeff45579e971382539bdcbebeecfb'
BACKEND = Path(__file__).resolve().parents[2]


async def command(arguments, *, cwd, environment):
    return await asyncio.to_thread(subprocess.run, arguments, cwd=cwd, env=environment,
        capture_output=True, text=True, encoding='utf-8', timeout=60,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)


def assert_success(result):
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.integration
@pytest.mark.parametrize('fresh_database_url', ['0024'], indirect=True)
async def test_old_receipts_upgrade_recovery_and_readonly_application_rollback(fresh_database_url, tmp_path):
    pytest.importorskip('pyarrow')
    environment = {**os.environ, 'MIGRATION_DATABASE_URL': fresh_database_url,
        'MIGRATION_DATABASE_OWNER_ROLE': '', 'XUNTRADE_LOAD_LOCAL_CONFIG': '0', 'PYTHONUTF8': '1'}
    archive = tmp_path / 'old-release.tar'
    result = await command(['git', 'archive', '--format=tar', '-o', str(archive), OLD_RELEASE, 'backend'],
        cwd=BACKEND.parent, environment=environment)
    assert_success(result)  # CI fetches this exact object; missing evidence must fail, not skip.
    old_root = tmp_path / 'old-release'; old_root.mkdir()
    with tarfile.open(archive) as bundle:
        for member in bundle:
            target = (old_root / member.name).resolve()
            assert target.is_relative_to(old_root.resolve()) and (member.isdir() or member.isfile())
            if member.isdir(): target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                with bundle.extractfile(member) as source, target.open('wb') as destination:
                    shutil.copyfileobj(source, destination)
    old_backend = old_root / 'backend'
    old_environment = {**environment, 'PYTHONPATH': str(old_backend),
        'XUNTRADE_LEGACY_BACKEND_ROOT': str(old_backend)}
    # The pinned old POSIX file:// reader strips the leading slash. Its
    # compatible launch cwd is /, so that tmp/... resolves to /tmp/... .
    # Preserve the original source instead of patching away that old defect.
    old_cwd = Path(old_backend.anchor) if os.name != 'nt' else old_backend
    receipt_path = tmp_path / 'old-receipts.json'; objects = tmp_path / 'objects'
    probe = BACKEND / 'tests/legacy_release_probe.py'
    assert_success(await command([sys.executable, str(probe), 'seed', str(receipt_path), str(objects)],
        cwd=old_cwd, environment=old_environment))
    original = json.loads(receipt_path.read_text(encoding='utf-8'))
    object_hashes = {str(path.relative_to(objects)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in objects.rglob('*') if path.is_file()}
    connection = await asyncpg.connect(fresh_database_url)
    try:
        # Capture old rows before schema changes, including all timestamps and source/compile hashes.
        tables = ('factor.factor_runs', 'factor.factor_revisions', 'strategy.strategy_revisions',
            'strategy.user_strategy_drafts', 'strategy.user_strategy_revisions', 'backtest.backtest_runs',
            'core.artifacts', 'core.artifact_links')
        rows = {table: [dict(row) for row in await connection.fetch(f'select * from {table}')]
            for table in tables}
        new_backend = tmp_path / 'new-release/backend'
        (new_backend / 'scripts').mkdir(parents=True)
        shutil.copy2(BACKEND / 'scripts/migrate.py', new_backend / 'scripts/migrate.py')
        shutil.copytree(BACKEND / 'migrations', new_backend / 'migrations')
        fault = new_backend / 'migrations/0041_controlled_failure.sql'
        fault.write_text('create table core.controlled_upgrade_failure(value integer); select 1/0;', encoding='utf-8')
        migrate_environment = {**environment, 'PYTHONPATH': str(BACKEND)}
        arguments = [sys.executable, str(new_backend / 'scripts/migrate.py')]
        failed = await command([*arguments, '--adopt-existing'], cwd=BACKEND, environment=migrate_environment)
        assert failed.returncode != 0 and 'DivisionByZeroError' in failed.stderr, failed.stdout + failed.stderr
        assert await connection.fetchval('select count(*) from schema_migrations') == 40
        assert await connection.fetchval("select to_regclass('core.controlled_upgrade_failure')") is None
        fault.unlink()  # Only the test-owned migration is removed, never repository history.
        repeated = await command(arguments, cwd=BACKEND, environment=migrate_environment)
        assert_success(repeated)
        assert repeated.stdout.count('skipped ') == 40 and 'applied ' not in repeated.stdout
        applied = new_backend / 'migrations/0025_data_use_and_provenance.sql'
        saved = applied.read_bytes()
        try:
            applied.write_bytes(saved + b'\n-- controlled checksum mismatch\n')
            mismatch = await command(arguments, cwd=BACKEND, environment=migrate_environment)
            assert mismatch.returncode != 0 and 'migration checksum changed' in mismatch.stderr
        finally: applied.write_bytes(saved)
        for table, before in rows.items():
            columns = ','.join('"' + key + '"' for key in before[0]) if before else '*'
            after = [dict(row) for row in await connection.fetch(f'select {columns} from {table}')]
            assert sorted(map(repr, after)) == sorted(map(repr, before)), table
        assert await connection.fetchval('select bool_and(provenance is null) from market.dataset_snapshots')
        assert await connection.fetchval("select bool_and(validation_origin='LEGACY') from factor.factor_revisions")
        assert await connection.fetchval("select bool_and(report_scope='LEGACY') from factor.factor_validation_reports")
        from platforms.factor_hub.application.postgres_research_service import PostgresResearchService
        from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
        from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
        store = FilesystemArtifactStore(objects)
        snapshots = DatasetSnapshotService(database_url=fresh_database_url, artifact_store=store,
            query_bars=None, history_reader=None)
        research = PostgresResearchService(None, None, database_url=fresh_database_url, artifact_store=store, snapshots=snapshots)
        try:
            assert await research.get_run(original['run']['run_id']) == original['run']
            assert await research.get_strategy(original['strategy']['strategy_id']) == original['strategy']
            assert await research.get_backtest(original['report']['run_id']) == original['report']
            from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
            from platforms.data_hub.domain.data_use import DataUseDeniedError
            with pytest.raises(MiningConflict, match='LEGACY states are historical only'):
                await research.publish_factor(original['strategy']['factor_id'])
            with pytest.raises(DataUseDeniedError, match='SNAPSHOT_PROOF_INSUFFICIENT'):
                await research.create_backtest('strategy', original['strategy']['strategy_id'], 100000, 0)
        finally: await research.close()
        name = urlparse(fresh_database_url).path.lstrip('/')
        assert re.fullmatch('xuntradeagent_test_[0-9a-f]{32}', name)
        await connection.execute(f'alter database "{name}" set default_transaction_read_only=on')
        try:
            assert_success(await command([*arguments, '--plan'], cwd=BACKEND, environment=migrate_environment))
            assert_success(await command([sys.executable, str(probe), 'read', str(receipt_path), str(objects)],
                cwd=old_cwd, environment=old_environment))
        finally: await connection.execute(f'alter database "{name}" reset default_transaction_read_only')
        assert object_hashes == {str(path.relative_to(objects)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in objects.rglob('*') if path.is_file()}
    finally: await connection.close()
