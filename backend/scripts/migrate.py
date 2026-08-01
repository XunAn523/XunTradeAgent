"""Apply idempotent PostgreSQL reference-data migrations in lexical order."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path


async def main() -> None:
    try:
        import asyncpg
    except ImportError as exc:  # pragma: no cover - operational script
        raise RuntimeError("Install backend dependencies before running migrations") from exc

    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent",
    )
    migrations_dir = Path(__file__).resolve().parents[1] / "migrations"
    connection = await asyncpg.connect(database_url, command_timeout=10)
    try:
        for path in sorted(migrations_dir.glob("*.sql")):
            async with connection.transaction():
                await connection.execute(path.read_text(encoding="utf-8"))
            print(f"applied {path.name}")
    finally:
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
