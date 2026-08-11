"""Verify ClickHouse canonical fact projection without using FINAL queries."""

from __future__ import annotations

import os


def main() -> None:
    import clickhouse_connect

    url = os.getenv("CLICKHOUSE_URL", "http://localhost:8123")
    host_port = url.removeprefix("http://").removeprefix("https://").split("/")[0]
    host, _, raw_port = host_port.partition(":")
    client = clickhouse_connect.get_client(
        host=host,
        port=int(raw_port or "8123"),
        username=os.getenv("CLICKHOUSE_USER", "xuntradeagent"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "xuntradeagent_dev_only"),
    )
    tables = client.command("SELECT count() FROM system.tables WHERE database = 'market_data'")
    if int(tables) < 5:
        raise RuntimeError("ClickHouse market_data DDL is incomplete")
    client.command("SELECT count() FROM market_data.canonical_bar_latest_v1")
    print(f"market fact verification passed ({tables} market_data tables)")


if __name__ == "__main__":
    main()
