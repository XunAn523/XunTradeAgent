from __future__ import annotations

import argparse
import asyncio
import json
import os
from dataclasses import dataclass
from typing import Any

from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository

try:
    from prometheus_client import Counter, Gauge

    OUTBOX_PUBLISHED = Counter("xuntrade_outbox_published_total", "Published outbox events", ["event_type"])
    OUTBOX_FAILED = Counter("xuntrade_outbox_failed_total", "Failed outbox publishes", ["event_type"])
    OUTBOX_LEASED = Gauge("xuntrade_outbox_leased_events", "Outbox events in the current publish batch")
except ImportError:  # pragma: no cover - prometheus is a runtime dependency
    OUTBOX_PUBLISHED = OUTBOX_FAILED = OUTBOX_LEASED = None


@dataclass(frozen=True, slots=True)
class PublisherSettings:
    database_url: str
    bootstrap_servers: str
    batch_size: int = 100
    poll_seconds: float = 1.0

    @classmethod
    def from_environment(cls) -> "PublisherSettings":
        return cls(
            database_url=os.getenv(
                "DATABASE_URL",
                "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent",
            ),
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
            batch_size=int(os.getenv("OUTBOX_BATCH_SIZE", "100")),
            poll_seconds=float(os.getenv("OUTBOX_POLL_SECONDS", "1")),
        )


class KafkaOutboxPublisher:
    def __init__(self, settings: PublisherSettings) -> None:
        self._settings = settings
        self._outbox = PostgresOutboxRepository(settings.database_url)
        self._producer: Any | None = None

    async def start(self) -> None:
        from aiokafka import AIOKafkaProducer

        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._settings.bootstrap_servers,
            value_serializer=lambda payload: json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8"),
            acks="all",
            enable_idempotence=True,
        )
        await self._producer.start()

    async def publish_once(self) -> int:
        if self._producer is None:
            raise RuntimeError("publisher is not started")
        events = await self._outbox.lease_batch(limit=self._settings.batch_size)
        if OUTBOX_LEASED is not None:
            OUTBOX_LEASED.set(len(events))
        published = 0
        for event in events:
            envelope = {
                "event_id": event.event_id,
                "event_type": event.event_type,
                "schema_version": event.schema_version,
                "occurred_at": event.occurred_at.isoformat(),
                "correlation_id": event.correlation_id,
                "causation_id": event.causation_id,
                "dedup_key": event.dedup_key,
                "tenant_id": event.tenant_id,
                "payload": event.payload,
            }
            try:
                await self._producer.send_and_wait(
                    event.event_type,
                    key=event.dedup_key,
                    value=envelope,
                )
            except Exception as exc:
                await self._outbox.mark_failed(
                    event.event_id, failure_class=type(exc).__name__, retry_after_seconds=5
                )
                if OUTBOX_FAILED is not None:
                    OUTBOX_FAILED.labels(event.event_type).inc()
            else:
                await self._outbox.mark_published(event.event_id)
                if OUTBOX_PUBLISHED is not None:
                    OUTBOX_PUBLISHED.labels(event.event_type).inc()
                published += 1
        return published

    async def close(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None
        await self._outbox.close()


async def _run(once: bool) -> None:
    publisher = KafkaOutboxPublisher(PublisherSettings.from_environment())
    await publisher.start()
    try:
        while True:
            count = await publisher.publish_once()
            if once:
                print(f"published {count} event(s)")
                return
            await asyncio.sleep(0 if count else publisher._settings.poll_seconds)
    finally:
        await publisher.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish committed PostgreSQL outbox events to Kafka")
    parser.add_argument("--once", action="store_true", help="publish one leased batch and exit")
    arguments = parser.parse_args()
    asyncio.run(_run(arguments.once))


if __name__ == "__main__":
    main()
