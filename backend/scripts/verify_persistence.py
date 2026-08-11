"""Check the local PostgreSQL authority tables required by the durable MVP."""

from __future__ import annotations

import asyncio
import os


REQUIRED_TABLES = (
    "core.outbox_events",
    "core.artifacts",
    "market.dataset_snapshots",
    "portfolio.watchlist_items",
    "factor.factor_runs",
    "strategy.strategies",
    "backtest.backtest_runs",
    "agent.analysis_runs",
    "trading.order_intents",
    "trading.orders",
)


async def main() -> None:
    import asyncpg

    url = os.getenv(
        "DATABASE_URL",
        "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent",
    )
    connection = await asyncpg.connect(url)
    try:
        migrations = await connection.fetchval("select count(*) from public.schema_migrations")
        missing: list[str] = []
        for name in REQUIRED_TABLES:
            schema, table = name.split(".", 1)
            exists = await connection.fetchval("select to_regclass($1) is not null", f"{schema}.{table}")
            if not exists:
                missing.append(name)
        if missing:
            raise RuntimeError(f"missing durable tables: {', '.join(missing)}")
        print(f"persistence verification passed ({migrations} migrations, {len(REQUIRED_TABLES)} authority tables)")
    finally:
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
