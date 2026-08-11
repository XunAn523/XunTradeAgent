"""Apply idempotent ClickHouse DDL files to an existing local data volume."""

from __future__ import annotations

import os
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DDL_DIR = ROOT / "infra" / "clickhouse" / "init"


def _connection_parts(url: str) -> tuple[str, int]:
    target = url.removeprefix("http://").removeprefix("https://").split("/", 1)[0]
    host, separator, port = target.partition(":")
    return host, int(port if separator else "8123")


def main() -> None:
    import clickhouse_connect

    host, port = _connection_parts(os.getenv("CLICKHOUSE_URL", "http://host.docker.internal:8123"))
    client = clickhouse_connect.get_client(
        host=host,
        port=port,
        username=os.getenv("CLICKHOUSE_USER", "xuntradeagent"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "xuntradeagent_dev_only"),
    )
    for path in sorted(DDL_DIR.glob("*.sql")):
        material = "\n".join(
            line for line in path.read_text(encoding="utf-8").splitlines() if not line.lstrip().startswith("--")
        )
        statements = [part.strip() for part in material.split(";") if part.strip()]
        for statement in statements:
            client.command(statement)
        print(f"applied {path.name}")


if __name__ == "__main__":
    main()
