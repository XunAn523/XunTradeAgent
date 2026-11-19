"""Durable exact-fact processing; commit only the completed Kafka partition."""
from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
import logging
import os

from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
from platforms.shared.adapters.postgres.consumer_repository import PostgresConsumerRepository,TERMINAL
from platforms.trading_hub.application.closed_bar_consumer import ClosedBarConsumer,ConsumptionBudget
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from platforms.shared.runtime.database import resolve_database_url
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat
from apps.trading_service.strategy_routing import build_paper_routing


class PartitionOwnershipLost(RuntimeError):
    pass


async def process_until_terminal(message,processor,commit_offset,*,retry_seconds=1):
    """Retry the same record; failed persistence never advances a partition."""
    if not 0.01<=retry_seconds<=10:
        raise ValueError('invalid consumer retry interval')
    logger=logging.getLogger(__name__)
    while True:
        try:
            outcome=await processor.process(message)
            if outcome['state'] in TERMINAL:
                await commit_offset(message.topic,message.partition,message.offset+1)
                return outcome
        except PartitionOwnershipLost:
            raise
        except Exception as exc:
            logger.warning('Paper delivery %s:%s@%s will retry after %s',message.topic,message.partition,message.offset,type(exc).__name__)
        await asyncio.sleep(retry_seconds)


async def main():
    from apps.market_gateway.config import MarketGatewaySettings
    MarketGatewaySettings.from_environment()
    from aiokafka import AIOKafkaConsumer
    from aiokafka.errors import CommitFailedError,IllegalStateError
    from aiokafka.structs import TopicPartition
    database_url=resolve_database_url()
    reader=ClickHouseMarketFactStore(os.getenv('CLICKHOUSE_URL','http://localhost:8123'),
        os.getenv('CLICKHOUSE_USER','xuntradeagent'),os.getenv('CLICKHOUSE_PASSWORD','xuntradeagent_dev_only'),
        connect_timeout=2,read_timeout=3,query_retries=0)
    matcher=PostgresPaperMatchingService(database_url)
    group_id=os.getenv('PAPER_MATCHING_GROUP_ID','xuntradeagent-paper-matching-v1')
    repository=PostgresConsumerRepository(database_url,consumer_name=group_id)
    budget=ConsumptionBudget(max_wait_seconds=int(os.getenv('PAPER_FACT_WAIT_SECONDS','120')),
        max_attempts=int(os.getenv('PAPER_FACT_MAX_ATTEMPTS','30')),
        fact_timeout_seconds=float(os.getenv('PAPER_FACT_TIMEOUT_SECONDS','5')))
    routing=build_paper_routing(reader,matcher.writer)
    processor=ClosedBarConsumer(repository=repository,reader=reader,matcher=matcher,budget=budget,router=routing.router if routing else None)
    consumer=AIOKafkaConsumer('market.bar.closed.v1',bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS','localhost:9094'),
        group_id=group_id,enable_auto_commit=False,auto_offset_reset='earliest',max_poll_interval_ms=600000)
    async def commit_offset(topic,partition,offset):
        key=TopicPartition(topic,partition)
        if key not in consumer.assignment():
            raise PartitionOwnershipLost('Kafka partition was reassigned')
        try:
            await asyncio.wait_for(consumer.commit({key:offset}),timeout=5)
        except (CommitFailedError,IllegalStateError) as exc:
            raise PartitionOwnershipLost('Kafka group generation changed') from exc
    async with AsyncExitStack() as cleanup:
        if routing:cleanup.push_async_callback(routing.close)
        cleanup.push_async_callback(reader.close)
        cleanup.push_async_callback(matcher.close)
        cleanup.push_async_callback(repository.close)
        cleanup.push_async_callback(consumer.stop)
        health=await cleanup.enter_async_context(WorkerHeartbeat(database_url,'paper-matching',scope_name=group_id,
            capabilities={'paper_strategy_routing':bool(routing and routing.classic),'workflow_bundle_routing':bool(routing and routing.bundle)}))
        await asyncio.wait_for(consumer.start(),timeout=15)
        health.mark('READY')
        async for message in consumer:
            try:
                await process_until_terminal(message,processor,commit_offset)
            except PartitionOwnershipLost:
                logging.getLogger(__name__).warning('Paper partition ownership changed; durable receipts retained')


if __name__=='__main__':
    asyncio.run(main())
