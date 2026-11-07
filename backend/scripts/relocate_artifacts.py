"""Relocate verified READY artifacts to a filesystem store without changing identity.

The source directory must already contain the content-addressed backup. This
command never downloads objects, deletes source objects, or rewrites payloads.
Default operation is read-only; --apply changes only registered storage URIs.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import tempfile
from uuid import UUID

import asyncpg

from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.shared.runtime.database import resolve_database_url, resolve_environment_value

MAX_OBJECT_BYTES = 64 * 1024 * 1024
MAX_ARTIFACTS = 10000


class RelocationConflict(RuntimeError):
    pass


async def relocate(database_url: str, source_root: Path, target_root: Path, *,
        apply: bool = False, owner_role: str | None = None) -> dict:
    source_root = source_root.resolve(strict=True)
    target_root = target_root.resolve()
    if not source_root.is_dir(): raise ValueError('Source backup must be a directory')
    connection = await asyncpg.connect(database_url, command_timeout=30)
    try:
        if owner_role:
            # Quote the role as an identifier; no SQL text is accepted as a role.
            await connection.execute('set role "' + owner_role.replace('"', '""') + '"')
        async with connection.transaction(readonly=True):
            rows = await connection.fetch("""select artifact_id,tenant_id,kind,uri,content_type,byte_size,
                sha256,schema_fingerprint,retention_class,state from core.artifacts
                where state='READY' order by artifact_id limit $1""", MAX_ARTIFACTS + 1)
        if len(rows) > MAX_ARTIFACTS: raise ValueError('Relocation exceeds artifact-count budget')
        plans = []
        for row in rows:
            tenant = str(UUID(str(row['tenant_id'])))
            digest = row['sha256'].strip()
            if len(digest) != 64 or any(char not in '0123456789abcdef' for char in digest):
                raise RelocationConflict('Invalid registered artifact digest')
            size = row['byte_size']
            if not 0 <= size <= MAX_OBJECT_BYTES: raise RelocationConflict('Artifact exceeds byte budget')
            relative = Path(tenant) / 'sha256' / digest[:2] / digest
            source = source_root / relative
            if source.is_symlink() or not source.resolve().is_relative_to(source_root):
                raise RelocationConflict('Backup content escapes source directory')
            if not source.is_file() or source.stat().st_size != size:
                raise RelocationConflict('Backup content is missing or has a different size')
            raw = await asyncio.to_thread(source.read_bytes)
            if len(raw) != size or hashlib.sha256(raw).hexdigest() != digest:
                raise RelocationConflict('Backup content differs from registered digest')
            destination = target_root / relative
            if not destination.resolve().is_relative_to(target_root):
                raise RelocationConflict('Destination escapes target directory')
            plans.append((dict(row), source, destination.as_uri()))
        changed = [(row, path, uri) for row, path, uri in plans if row['uri'] != uri]
        if apply:
            store = FilesystemArtifactStore(target_root)
            # Immutable publication precedes the metadata transaction. A failure
            # can leave unreferenced content, never a partial referenced object.
            for row, path, uri in plans:
                raw = await asyncio.to_thread(path.read_bytes)
                if len(raw) != row['byte_size'] or hashlib.sha256(raw).hexdigest() != row['sha256'].strip():
                    raise RelocationConflict('Backup content changed after planning')
                published = await store.put_immutable(raw, tenant_id=str(row['tenant_id']),
                    artifact_id=str(row['artifact_id']), kind=row['kind'], content_type=row['content_type'],
                    retention_class=row['retention_class'], schema_fingerprint=row['schema_fingerprint'])
                if published.uri != uri: raise RelocationConflict('Published location differs from plan')
            async with connection.transaction():
                locked = await connection.fetch("""select artifact_id,tenant_id,kind,uri,content_type,byte_size,
                    sha256,schema_fingerprint,retention_class,state from core.artifacts
                    where state='READY' order by artifact_id for update""")
                if [dict(row) for row in locked] != [row for row, _, _ in plans]:
                    raise RelocationConflict('Artifact metadata changed after planning; nothing relocated')
                for row, _, uri in changed:
                    await connection.execute('update core.artifacts set uri=$2 where artifact_id=$1', row['artifact_id'], uri)
        return {'state': 'APPLIED' if apply else 'PLAN', 'verified_artifacts': len(plans),
            'changed_locations': len(changed), 'unchanged_locations': len(plans) - len(changed),
            'locations': [{'artifact_id': str(row['artifact_id']), 'sha256': row['sha256'].strip(),
                'old_uri': row['uri'], 'new_uri': uri} for row, _, uri in changed]}
    finally:
        await connection.close()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-root', type=Path, required=True)
    parser.add_argument('--target-root', type=Path, required=True)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--receipt', type=Path, required=True, help='Private local report path; never commit')
    arguments = parser.parse_args()
    # Refuse overwriting a prior audit receipt before making any changes.
    with arguments.receipt.open('x', encoding='utf-8') as output:
        json.dump({'state': 'PREPARED', 'source_root': str(arguments.source_root.resolve()),
            'target_root': str(arguments.target_root.resolve())}, output, ensure_ascii=False)
        output.flush(); os.fsync(output.fileno())
    database_url = resolve_environment_value('MIGRATION_DATABASE_URL') or resolve_database_url()
    report = await relocate(database_url, arguments.source_root, arguments.target_root,
        apply=arguments.apply, owner_role=resolve_environment_value('MIGRATION_DATABASE_OWNER_ROLE') or None)
    descriptor, name = tempfile.mkstemp(dir=arguments.receipt.parent, prefix=arguments.receipt.name + '.')
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8') as output:
            json.dump(report, output, ensure_ascii=False, indent=2)
            output.flush(); os.fsync(output.fileno())
        os.replace(temporary, arguments.receipt)
    finally: temporary.unlink(missing_ok=True)
    print(json.dumps({key: value for key, value in report.items() if key != 'locations'}))


if __name__ == '__main__':
    asyncio.run(main())
