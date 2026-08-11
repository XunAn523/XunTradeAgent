"""Collect a bounded canonical historical page into the durable event pipeline.

The command deliberately has no browser/API surface and accepts no raw object
paths.  It is the local development equivalent of a scheduled Data Hub
backfill: Provider -> canonical transformer -> PostgreSQL batch/outbox ->
Kafka -> Flink -> ClickHouse.
"""

from __future__ import annotations

import argparse
import asyncio

from apps.market_gateway.bootstrap import build_services
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


async def _run(args: argparse.Namespace) -> None:
    services = build_services()
    try:
        bars = await services.query_bars.collect_history(
            provider_id=args.provider_id,
            instrument_id=args.instrument_id,
            timeframe=CanonicalTimeframe(args.timeframe),
            limit=args.limit,
        )
        first = bars[0].open_time.isoformat() if bars else "none"
        last = bars[-1].open_time.isoformat() if bars else "none"
        print(f"enqueued {len(bars)} canonical bars ({first} -> {last})")
    finally:
        await services.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Durably enqueue a canonical market-history backfill")
    parser.add_argument("--provider-id", required=True)
    parser.add_argument("--instrument-id", required=True)
    parser.add_argument("--timeframe", required=True, choices=[item.value for item in CanonicalTimeframe])
    parser.add_argument("--limit", type=int, default=2_000, choices=range(1, 50_001))
    args = parser.parse_args()
    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
