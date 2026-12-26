"""All data, the approved helper and its restore target live in tmp_path."""
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import host_guardian as host

HELPER = """
from pathlib import Path
import os
import shutil
from scripts.backup_manifest import summarize_rows, write_from_env

root = Path(__file__).resolve().parent
backup = root / os.environ['XUNTRADE_BACKUP_ID']
restore = backup / 'restored'
restore.mkdir(parents=True)
files, original, recovered = {}, {}, {}
for group in ('postgres', 'clickhouse', 'pgvector', 'artifacts'):
    source = root / (group + '.sample')
    artifact = backup / (group + '.dump')
    shutil.copyfile(source, artifact)
    shutil.copyfile(artifact, restore / group)
    files[group] = [artifact]
    original[group] = {'items': summarize_rows(source.read_bytes().splitlines())}
    recovered[group] = {'items': summarize_rows((restore / group).read_bytes().splitlines())}
write_from_env(root, files=files, source_id='original', restore_id='sandbox',
               source=original, restored=recovered)
if (root/'corrupt').exists():
    artifact.write_bytes(b'bad')
"""


@pytest.fixture
def harness(tmp_path, monkeypatch):
    helper = tmp_path/'restore.py'
    helper.write_text(HELPER, encoding='utf-8')
    for group in ('postgres', 'clickhouse', 'pgvector', 'artifacts'):
        (tmp_path/(group+'.sample')).write_bytes(b'one\ntwo\n')
    config = tmp_path/'guardian.json'
    host.write(config, dict(control_root=str(tmp_path), state_directory=str(tmp_path/'state'),
                            backup_helper=str(helper), backup_policy='manifest-v1',
                            backup_helper_sha256=hashlib.sha256(helper.read_bytes()).hexdigest(),
                            readiness_url='local-ready', collection_health_url='local-health',
                            backup_environment={'PYTHONPATH': str(Path(__file__).resolve().parents[2])}))
    guardian = host.Guardian(config)
    meta = {'source_sha':'a'*40}
    health = dict(state='KNOWN', sources=[dict(unresolved_dead=199, lineage_unknown=0)],
                  projections=dict(oldest_pending_seconds=0))
    monkeypatch.setattr(host, 'disk_budget', lambda *_: 10**12)
    monkeypatch.setattr(guardian, 'dependencies', lambda: None)
    monkeypatch.setattr(guardian, 'ensure_release', lambda: None)
    monkeypatch.setattr(guardian, 'release', lambda: (meta, None, None))

    def mock_get(_, url):
        body = {'status':'ready'} if url == 'local-ready' else health
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda:body)
    monkeypatch.setattr(host.httpx.Client, 'get', mock_get)
    return guardian, guardian.state/'last-backup.json', meta, health


def test_dead_market_history_does_not_starve_backups(harness):
    guardian, receipt, meta, health = harness
    event = guardian.tick()
    assert event['reasons'] == ['COLLECTION_REQUIRES_REVIEW'] and event['state'] == 'DEGRADED'
    assert event['backup']['state'] == 'COMPLETED'
    first = host.read(receipt)
    assert first['source_sha'] == meta['source_sha']
    assert first['counts'] == dict(postgres=2, clickhouse=2, pgvector=2, artifacts=2)
    assert guardian.tick()['backup']['state'] == 'CURRENT'
    assert host.read(receipt) == first
    meta['source_sha'] = 'c'*40
    health['sources'].clear()
    assert guardian.tick()['state'] == 'READY'
    assert host.read(receipt)['backup_id'] != first['backup_id']
    assert 'original' not in json.dumps(event)


def test_corruption_never_overwrites_last_verified_backup(harness):
    guardian, receipt, _, _ = harness
    guardian.tick()
    last = host.read(receipt)
    last['completed_epoch'] -= 90000
    host.write(receipt, last)
    (guardian.root/'corrupt').touch()
    event = guardian.tick()
    assert event['backup']['age_seconds'] >= 90000
    assert {'BACKUP_OVERDUE', 'BACKUP_RESTORE_FAILED'} <= set(event['reasons'])
    assert guardian.tick()['backup']['state'] == 'RETRY_WAIT'
    assert host.read(receipt) == last


@pytest.mark.parametrize('fault', ['dependency', 'release', 'low_disk', 'lag', 'disabled', 'unknown'])
def test_guards_still_block_backup(harness, monkeypatch, fault):
    guardian, receipt, _, health = harness

    def reject(*args):
        raise OSError('sensitive')
    if fault == 'dependency':
        monkeypatch.setattr(guardian, 'dependencies', reject)
    if fault == 'release':
        monkeypatch.setattr(guardian, 'ensure_release', reject)
    if fault == 'low_disk':
        monkeypatch.setattr(host, 'disk_budget', reject)
    if fault == 'lag':
        health['projections']['oldest_pending_seconds'] = 301
    if fault == 'unknown':
        health['state'] = 'UNKNOWN'
    event = guardian.tick(backup=fault != 'disabled')
    assert event['backup']['state'] == ('DISABLED' if fault == 'disabled' else 'BLOCKED')
    assert not receipt.exists() and 'sensitive' not in str(event)


def test_successful_exit_alone_is_not_a_manifest(harness):
    guardian, receipt, _, _ = harness
    helper = Path(guardian.config['backup_helper'])
    helper.write_text('pass\n')
    guardian.config['backup_helper_sha256'] = hashlib.sha256(helper.read_bytes()).hexdigest()
    assert guardian.tick()['backup']['state'] == 'FAILED'
    assert not receipt.exists()
    guardian.config['backup_policy'] = 'helper-v1'
    host.write(guardian.path, guardian.config)
    legacy = host.Guardian(guardian.path)
    legacy.backup()
    assert host.read(receipt)['policy'] == 'helper-v1'
    assert guardian._backup_age() is None
