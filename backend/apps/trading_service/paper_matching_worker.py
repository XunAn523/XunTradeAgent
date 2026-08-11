"""Kafka consumer that performs next-closed-bar Paper matching."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime

from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService


async def main() -> None:
    from aiokafka import AIOKafkaConsumer

    database_url = os.getenv(
        "DATABASE_URL",
        "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent",
    )
    reader = ClickHouseMarketFactStore(
        os.getenv("CLICKHOUSE_URL", "http://localhost:8123"),
        os.getenv("CLICKHOUSE_USER", "xuntradeagent"),
        os.getenv("CLICKHOUSE_PASSWORD", "xuntradeagent_dev_only"),
    )
    matcher = PostgresPaperMatchingService(database_url)
    consumer = AIOKafkaConsumer(
        "market.bar.closed.v1",
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
        group_id="xuntradeagent-paper-matching-v1",
        enable_auto_commit=False,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    await consumer.start()
    try:
        async for message in consumer:
            payload = message.value.get("payload", {})
            open_time = datetime.fromisoformat(payload["open_time"])
            history = await reader.read_closed_bars(
                instrument_id=payload["instrument_id"],
                timeframe=payload["timeframe"],
                start_at=open_time,
                end_at=open_time,
                limit=1,
            )
            if history.bars:
                await matcher.match_closed_bar(history.bars[-1])
            await consumer.commit()
    finally:
        await consumer.stop()
        await matcher.close()
        await reader.close()


if __name__ == "__main__":
    asyncio.run(main())
