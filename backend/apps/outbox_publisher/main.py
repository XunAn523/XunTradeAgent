from __future__ import annotations

import argparse
import asyncio
from contextlib import suppress
import json
import math
import os
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository
from platforms.shared.runtime.database import resolve_database_url
from platforms.shared.kernel.market_stream import MARKET_EVENTS,market_stream_key
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat

try:
    from prometheus_client import Counter, Gauge

    OUTBOX_PUBLISHED = Counter("xuntrade_outbox_published_total", "Published outbox events", ["event_type"])
    OUTBOX_FAILED = Counter("xuntrade_outbox_failed_total", "Failed outbox publishes", ["event_type"])
    OUTBOX_LEASED = Gauge("xuntrade_outbox_leased_events", "Outbox events in the current publish batch")
    OUTBOX_LEASE_LOST = Counter("xuntrade_outbox_lease_lost_total", "Outbox deliveries whose lease was lost")
except ImportError:  # pragma: no cover - prometheus is a runtime dependency
    OUTBOX_PUBLISHED = OUTBOX_FAILED = OUTBOX_LEASED = OUTBOX_LEASE_LOST = None


@dataclass(frozen=True, slots=True)
class PublisherSettings:
    database_url: str
    bootstrap_servers: str
    batch_size: int = 100
    poll_seconds: float = 1.0
    lease_seconds: int = 30
    max_retries: int = 10
    send_timeout_seconds: float = 10

    def __post_init__(self):
        if (any(type(value) is not int for value in (self.batch_size,self.lease_seconds,self.max_retries))
                or any(type(value) not in {int,float} for value in (self.poll_seconds,self.send_timeout_seconds))
                or not 1<=self.batch_size<=1000 or not 1<=self.lease_seconds<=300 or not 1<=self.max_retries<=100
                or not math.isfinite(self.poll_seconds) or not 0.01<=self.poll_seconds<=60
                or not math.isfinite(self.send_timeout_seconds) or not 0<self.send_timeout_seconds<=60):
            raise ValueError("invalid outbox publisher resource or retry configuration")

    @classmethod
    def from_environment(cls) -> "PublisherSettings":
        return cls(
            database_url=resolve_database_url(),
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
            batch_size=int(os.getenv("OUTBOX_BATCH_SIZE", "100")),
            poll_seconds=float(os.getenv("OUTBOX_POLL_SECONDS", "1")),
            lease_seconds=int(os.getenv("OUTBOX_LEASE_SECONDS","30")),
            max_retries=int(os.getenv("OUTBOX_MAX_RETRIES","10")),
            send_timeout_seconds=float(os.getenv("OUTBOX_SEND_TIMEOUT_SECONDS","10")),
        )


class KafkaOutboxPublisher:
    def __init__(self, settings: PublisherSettings) -> None:
        self._settings = settings
        self._outbox = PostgresOutboxRepository(settings.database_url)
        self._producer: Any | None = None
        self._worker_id="outbox-publisher-"+uuid4().hex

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
        events = await self._outbox.lease_batch(worker_id=self._worker_id,limit=self._settings.batch_size,
            lease_seconds=self._settings.lease_seconds,max_retries=self._settings.max_retries)
        if OUTBOX_LEASED is not None:
            OUTBOX_LEASED.set(len(events))
        published = 0
        pending={event.event_id:event for event in events}
        lost=set()
        async def renew():
            while pending:
                await asyncio.sleep(min(5,self._settings.lease_seconds/3))
                requested=list(pending.values())
                try:
                    owned=await self._outbox.renew_batch(requested,lease_seconds=self._settings.lease_seconds)
                    lost.update({event.event_id for event in requested}-owned)
                except Exception:
                    lost.update(event.event_id for event in requested)
                    return
        keeper=asyncio.create_task(renew())
        try:
            for event in events:
                try:
                    if event.event_id in lost or event.event_id not in await self._outbox.renew_batch([event],lease_seconds=self._settings.lease_seconds):
                        if OUTBOX_LEASE_LOST is not None:
                            OUTBOX_LEASE_LOST.inc()
                        continue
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
                        key=event.dedup_key
                        from platforms.shared.kernel.dispatch import dispatch_topics
                        if event.event_type in dispatch_topics():key=event.payload.get('partition_key',key)
                        if event.event_type in MARKET_EVENTS:
                            key=market_stream_key(event.tenant_id,event.event_type,event.payload)
                            if event.stream_key!=key:
                                raise ValueError('Persisted market stream identity is missing or changed')
                        await asyncio.wait_for(self._producer.send_and_wait(event.event_type,key=key,value=envelope),
                            timeout=self._settings.send_timeout_seconds)
                    except Exception as exc:
                        owned=await self._outbox.mark_failed(event.event_id,event.lease_token,failure_class=type(exc).__name__,
                            retry_after_seconds=5,max_retries=self._settings.max_retries)
                        if OUTBOX_FAILED is not None:
                            OUTBOX_FAILED.labels(event.event_type).inc()
                    else:
                        owned=await self._outbox.mark_published(event.event_id,event.lease_token)
                        if owned:
                            if OUTBOX_PUBLISHED is not None:
                                OUTBOX_PUBLISHED.labels(event.event_type).inc()
                            published += 1
                    if not owned and OUTBOX_LEASE_LOST is not None:
                        OUTBOX_LEASE_LOST.inc()
                finally:
                    pending.pop(event.event_id,None)
        finally:
            keeper.cancel()
            with suppress(asyncio.CancelledError):
                await keeper
            if OUTBOX_LEASED is not None:
                OUTBOX_LEASED.set(0)
        return published

    async def close(self) -> None:
        try:
            if self._producer is not None:
                await self._producer.stop()
        finally:
            self._producer = None
            await self._outbox.close()


async def _run(once: bool) -> None:
    from apps.market_gateway.config import MarketGatewaySettings
    MarketGatewaySettings.from_environment()
    publisher = KafkaOutboxPublisher(PublisherSettings.from_environment())
    try:
        async with WorkerHeartbeat(publisher._settings.database_url,'outbox-publisher',worker_id=publisher._worker_id) as health:
            await asyncio.wait_for(publisher.start(),timeout=15)
            health.mark('READY')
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
