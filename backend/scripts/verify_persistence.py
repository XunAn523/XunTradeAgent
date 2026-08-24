"""Check the local PostgreSQL authority tables required by the durable MVP."""

from __future__ import annotations

import asyncio

from platforms.shared.runtime.database import resolve_database_url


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

    url = resolve_database_url()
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
