"""Use only tiny local exports and separately read restore fixtures."""
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from scripts.backup_manifest import COMPONENTS, summarize_rows, verify_manifest, write_from_env


RELEASE = "demo-release-1"


@pytest.fixture
def sample(tmp_path, monkeypatch):
    root = tmp_path / "lab"
    root.mkdir()
    path = root / "manifest.json"
    uid = str(uuid4())
    monkeypatch.setenv("XUNTRADE_BACKUP_ID", uid)
    monkeypatch.setenv("XUNTRADE_BACKUP_RELEASE", RELEASE)
    monkeypatch.setenv("XUNTRADE_BACKUP_MANIFEST", str(path))
    files, source, restored = {}, {}, {}
    for component in COMPONENTS:
        exports = root / component
        exports.mkdir()
        files[component], source[component], restored[component] = [], {}, {}
        for table in ("first", "second"):
            rows = [f"{component}/{table}/{k}".encode() for k in (1, 2)]
            dump = exports / (table + ".dump")
            dump.write_bytes(b"\n".join(rows))
            files[component].append(dump)
            source[component][table] = summarize_rows(rows)
            copy = tmp_path / f"{component}-{table}.restore"
            copy.write_bytes(dump.read_bytes())
            restored[component][table] = summarize_rows(copy.read_bytes().splitlines())
    options = dict(source_id="source-1", restore_id="restore-2", files=files, source=source, restored=restored)
    return root, path, uid, options


@pytest.mark.parametrize("preallocated", [True, False])
def test_manifest_receipt_checks_real_files_and_separate_results(sample, preallocated):
    root, path, uid, options = sample
    if preallocated:
        path.touch()
    assert write_from_env(root, **options) == path
    before = path.read_bytes()
    assert verify_manifest(path, root, RELEASE) == {
        "manifest_sha256": hashlib.sha256(before).hexdigest(),
        "backup_id": uid,
        "counts": dict.fromkeys(COMPONENTS, 4),
    }
    assert json.loads(before)["files"]["postgres"][0]["path"] == "postgres/first.dump"
    with pytest.raises(ValueError, match="already exists"):
        write_from_env(root, **options)
    assert path.read_bytes() == before
    with pytest.raises(ValueError, match="release"):
        verify_manifest(path, root, "different")


def test_row_hash_is_ordered_and_unambiguous():
    assert summarize_rows([b"a", b"bc"]) != summarize_rows([b"ab", b"c"])
    assert summarize_rows([b"a", b"bc"]) != summarize_rows([b"bc", b"a"])
    assert summarize_rows([])["rows"] == 0


@pytest.mark.parametrize("component", COMPONENTS)
def test_same_size_corruption_fails_for_every_component(sample, component):
    root, path, _, options = sample
    write_from_env(root, **options)
    file = options["files"][component][-1]
    file.write_bytes(b"x" * file.stat().st_size)
    with pytest.raises(ValueError, match="mismatch"):
        verify_manifest(path, root, RELEASE)


@pytest.mark.parametrize("change", [
    lambda d: d.update(backup_id="not-a-uuid"),
    lambda d: d.update(restore_id="SOURCE-1"),
    lambda d: d["source"].pop("postgres"),
    lambda d: d["restored"]["clickhouse"]["first"].update(rows=0),
    lambda d: d["restored"]["pgvector"]["first"].update(sha256="0" * 64),
    lambda d: d["restored"]["artifacts"]["first"].update(rows=True),
    lambda d: d["restored"]["artifacts"].clear(),
    lambda d: d["files"].pop("artifacts"),
    lambda d: d["files"]["pgvector"].clear(),
    lambda d: d["files"]["postgres"][0].update(size=0),
    lambda d: d["files"]["clickhouse"].append(d["files"]["postgres"][0]),
    lambda d: d["files"]["clickhouse"][0].update(path="../postgres-first.restore"),
    lambda d: d["files"]["artifacts"][0].update(path="artifacts/first.dump:ads"),
    lambda d: d["files"]["pgvector"][0].update(path="manifest.json"),
])
def test_manifest_rejects_damaged_or_untrusted_proofs(sample, change):
    root, path, _, options = sample
    write_from_env(root, **options)
    evidence = json.loads(path.read_bytes())
    change(evidence)
    path.write_text(json.dumps(evidence), encoding="utf-8")
    with pytest.raises(ValueError):
        verify_manifest(path, root, RELEASE)


def test_rejects_external_paths_and_missing_files(sample, tmp_path, monkeypatch):
    root, path, _, options = sample
    outside = tmp_path / "postgres-first.restore"
    dump = options["files"]["postgres"][0]
    options["files"]["postgres"][0] = outside
    with pytest.raises(ValueError):
        write_from_env(root, **options)
    assert not path.exists()
    options["files"]["postgres"][0] = dump
    write_from_env(root, **options)
    with pytest.raises(ValueError):
        verify_manifest(outside, root, RELEASE)
    dump.unlink()
    with pytest.raises(ValueError):
        verify_manifest(path, root, RELEASE)
    # Windows sandbox filesystems may forbid creating actual hard links.
    dump.write_bytes(outside.read_bytes())
    original_stat = Path.stat

    def linked_stat(file, **kwargs):
        info = original_stat(file, **kwargs)
        if file == dump and kwargs.get("follow_symlinks", True):
            return SimpleNamespace(st_nlink=2, st_mode=info.st_mode)
        return info

    monkeypatch.setattr(Path, "stat", linked_stat)
    with pytest.raises(ValueError, match="private regular file"):
        verify_manifest(path, root, RELEASE)


def test_no_publication_for_restore_mismatch_or_empty_dump(sample):
    root, path, _, options = sample
    options["restored"]["artifacts"]["first"]["rows"] = 3
    with pytest.raises(ValueError, match="Restored data mismatch"):
        write_from_env(root, **options)
    options["restored"]["artifacts"]["first"]["rows"] = 2
    options["files"]["postgres"][0].write_bytes(b"")
    with pytest.raises(ValueError, match="Empty backup file"):
        write_from_env(root, **options)
    assert not path.exists()
