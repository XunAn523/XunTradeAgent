"""Apply checksum-verified PostgreSQL migrations in lexical order."""

from __future__ import annotations

import asyncio
import argparse
import hashlib
import os
import re
from pathlib import Path

from platforms.shared.runtime.database import resolve_database_url, resolve_environment_value


LEGACY_MIGRATIONS = frozenset(f"{number:04d}" for number in range(1, 10))
_ROLE_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def _migration_database_url() -> str:
    """Prefer the DDL-only connection without breaking existing local setups."""

    return resolve_environment_value("MIGRATION_DATABASE_URL") or resolve_database_url()


def _migration_owner_role() -> str | None:
    """Return the optional no-login owner role used for DDL ownership."""

    role = resolve_environment_value("MIGRATION_DATABASE_OWNER_ROLE")
    if not role:
        return None
    if not _ROLE_IDENTIFIER.fullmatch(role):
        raise RuntimeError("MIGRATION_DATABASE_OWNER_ROLE must be a PostgreSQL role identifier")
    return role


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", action="store_true", help="print migration status without writing")
    parser.add_argument(
        "--adopt-existing",
        action="store_true",
        help="record an already-deployed 0001–0009 baseline without executing it",
    )
    return parser


def _migration_key(path: Path) -> str:
    return path.name.split("_", 1)[0]


async def main() -> None:
    arguments = _parser().parse_args()
    try:
        import asyncpg
    except ImportError as exc:  # pragma: no cover - operational script
        raise RuntimeError("Install backend dependencies before running migrations") from exc

    database_url = _migration_database_url()
    migration_owner_role = _migration_owner_role()
    migrations_dir = Path(__file__).resolve().parents[1] / "migrations"
    connection = await asyncpg.connect(database_url, command_timeout=10)
    try:
        if migration_owner_role:
            await connection.execute(f'SET ROLE "{migration_owner_role}"')
        ledger_exists = await connection.fetchval("select to_regclass('schema_migrations')") is not None
        if not arguments.plan:
            await connection.execute(
                """
                create table if not exists schema_migrations (
                    version text primary key,
                    checksum_sha256 text not null,
                    applied_at timestamptz not null default now(),
                    applied_by text not null default current_user
                )
                """
            )
            ledger_exists = True
        pending: list[tuple[Path, str]] = []
        for path in sorted(migrations_dir.glob("*.sql")):
            content = path.read_text(encoding="utf-8")
            checksum = hashlib.sha256(content.encode("utf-8")).hexdigest()
            recorded = await connection.fetchrow(
                "select checksum_sha256 from schema_migrations where version = $1", path.name
            ) if ledger_exists else None
            if recorded is not None:
                if recorded["checksum_sha256"] != checksum:
                    raise RuntimeError(f"migration checksum changed after application: {path.name}")
                print(f"skipped {path.name}")
                continue
            pending.append((path, checksum))

        if arguments.plan:
            for path, _ in pending:
                print(f"pending {path.name}")
            return

        for path, checksum in pending:
            if arguments.adopt_existing and _migration_key(path) in LEGACY_MIGRATIONS:
                await connection.execute(
                    "insert into schema_migrations (version, checksum_sha256, applied_by) values ($1, $2, 'adopt-existing')",
                    path.name,
                    checksum,
                )
                print(f"adopted {path.name}")
                continue
            content = path.read_text(encoding="utf-8")
            non_transactional = content.lstrip().startswith("-- migrate: no-transaction")
            if non_transactional:
                await connection.execute(content)
                await connection.execute(
                    "insert into schema_migrations (version, checksum_sha256) values ($1, $2)",
                    path.name,
                    checksum,
                )
                print(f"applied {path.name} (non-transactional)")
                continue
            async with connection.transaction():
                await connection.execute(content)
                await connection.execute(
                    "insert into schema_migrations (version, checksum_sha256) values ($1, $2)",
                    path.name,
                    checksum,
                )
            print(f"applied {path.name}")
    finally:
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
