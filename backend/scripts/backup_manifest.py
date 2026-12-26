"""Verify exported files and the trusted helper's independent restore results.

The helper must query both instances separately, using the same snapshot,
object selection, row order and encoding. This module never connects to them.
"""
from collections.abc import Iterable
import hashlib
import json
import os
from pathlib import Path, PureWindowsPath
import re
import stat
from uuid import UUID


COMPONENTS = ("postgres", "clickhouse", "pgvector", "artifacts")
MAX_BYTES = 16 * 1024 * 1024
FIELDS = {"format", "backup_id", "release", "source_id", "restore_id", "source", "restored", "files"}


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def summarize_rows(rows: Iterable[bytes]) -> dict:
    """Hash canonical rows in stable key order, preserving row boundaries."""
    digest = hashlib.sha256()
    count = 0
    for row in rows:
        _require(isinstance(row, bytes), "Row must be canonical bytes")
        digest.update(len(row).to_bytes(8, "big"))
        digest.update(row)
        count += 1
    return {"rows": count, "sha256": digest.hexdigest()}


def _path(root, value):
    """Only regular files strictly below root, with no links or alternate streams."""
    _require(isinstance(value, (str, Path)), "Invalid backup path")
    path = Path(value)
    relative = path.relative_to(root) if path.is_absolute() else path
    _require(relative.parts and not relative.anchor, "Invalid relative path")
    current = root
    for part in relative.parts:
        _require(part != ".." and not part.endswith((" ", ".")) and not re.search(r"[:\\\x00-\x1f]", part)
                 and not PureWindowsPath(part).is_reserved(), "Unsafe backup path")
        current /= part
        if current.is_symlink():
            raise ValueError("Linked backup path")
        if current.exists():
            info = current.lstat()
            _require(not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT,
                     "Reparse point in backup path")
    _require(current.resolve() == current, "Noncanonical backup path")
    if current.exists():
        info = current.stat()
        _require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "Expected private regular file")
    return current


def _export(root, path):
    with path.open("rb") as stream:
        before = os.fstat(stream.fileno())
        _require(before.st_size > 0, "Empty backup file")
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        after = path.stat()
        _require(os.path.samestat(before, after) and before.st_size == after.st_size
                 and before.st_mtime_ns == after.st_mtime_ns, "Backup file changed")
    return {"path": path.relative_to(root).as_posix(), "size": before.st_size, "sha256": digest}


def _files(root, target, groups, *, verify):
    _require(isinstance(groups, dict) and groups.keys() == set(COMPONENTS), "Missing backup components")
    seen = {target}
    result = {}
    for component, entries in groups.items():
        _require(isinstance(entries, (list, tuple)) and entries, "Missing backup files")
        result[component] = []
        for entry in entries:
            if verify:
                _require(isinstance(entry, dict) and type(entry.get("size")) is int
                         and isinstance(entry.get("path"), str) and not Path(entry["path"]).is_absolute(),
                         "Invalid backup file record")
            path = _path(root, entry["path"] if verify else entry)
            _require(path not in seen and path.is_file(), "Missing or duplicate backup file")
            seen.add(path)
            actual = _export(root, path)
            _require(not verify or actual == entry, "Backup file mismatch")
            result[component].append(actual)
    return result


def _proof(data, release):
    _require(isinstance(data, dict) and data.keys() == FIELDS and data["format"] == "xun-backup-v1",
             "Invalid backup manifest")
    _require(isinstance(release, str) and release.strip() and data["release"] == release,
             "Backup release mismatch")
    _require(isinstance(data["backup_id"], str), "Invalid backup ID")
    uid = UUID(data["backup_id"])
    _require(uid.int and str(uid) == data["backup_id"], "Invalid backup ID")
    for field in ("source_id", "restore_id"):
        label = data[field]
        _require(isinstance(label, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", label),
                 "Expected a non-secret instance label")
    _require(data["source_id"].casefold() != data["restore_id"].casefold(), "Restore must be isolated")
    for side in ("source", "restored"):
        groups = data[side]
        _require(isinstance(groups, dict) and groups.keys() == set(COMPONENTS), "Missing restore components")
        for objects in groups.values():
            _require(isinstance(objects, dict) and objects, "Missing restore objects")
            for name, proof in objects.items():
                _require(isinstance(name, str) and name.strip() and isinstance(proof, dict)
                         and proof.keys() == {"rows", "sha256"} and type(proof["rows"]) is int
                         and proof["rows"] >= 0 and isinstance(proof["sha256"], str)
                         and re.fullmatch("[0-9a-f]{64}", proof["sha256"]), "Invalid restore evidence")
    _require(data["source"] == data["restored"], "Restored data mismatch")
    return {key: sum(item["rows"] for item in objects.values()) for key, objects in data["source"].items()}


def write_from_env(root: Path, *, files, source_id, restore_id, source, restored) -> Path:
    """Publish once after an isolated restore. Each file list uses paths under root."""
    root = Path(root).resolve(strict=True)
    target = _path(root, os.environ["XUNTRADE_BACKUP_MANIFEST"])
    release = os.environ["XUNTRADE_BACKUP_RELEASE"]
    data = dict(format="xun-backup-v1", backup_id=os.environ["XUNTRADE_BACKUP_ID"], release=release,
                source_id=source_id, restore_id=restore_id, source=source, restored=restored, files={})
    _proof(data, release)
    data["files"] = _files(root, target, files, verify=False)
    raw = json.dumps(data, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
    _require(len(raw) <= MAX_BYTES, "Manifest too large")
    # The guardian reads this unique path only after a successful helper exit.
    with target.open("r+b" if target.exists() else "xb") as output:
        _require(os.fstat(output.fileno()).st_size == 0, "Backup manifest already exists")
        output.write(raw)
        output.flush()
        os.fsync(output.fileno())
    return target


def _unique(pairs):
    result = dict(pairs)
    _require(len(result) == len(pairs), "Duplicate manifest key")
    return result


def verify_manifest(path: Path, root: Path, release: str) -> dict:
    """Rehash every export before issuing a receipt without local paths or object names."""
    root = Path(root).resolve(strict=True)
    target = _path(root, path)
    with target.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    _require(len(raw) <= MAX_BYTES, "Manifest too large")
    data = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    counts = _proof(data, release)
    _files(root, target, data["files"], verify=True)
    return {"manifest_sha256": hashlib.sha256(raw).hexdigest(), "backup_id": data["backup_id"], "counts": counts}
