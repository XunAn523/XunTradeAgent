"""Explicit replay worker; no Kafka offset changes or implicit API execution."""
import argparse
import asyncio
from contextlib import AsyncExitStack
import logging
import os
import json

from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
from platforms.shared.adapters.postgres.consumer_replay_repository import PostgresConsumerReplayRepository
from platforms.shared.runtime.database import resolve_database_url
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat
from platforms.trading_hub.application.closed_bar_consumer import ClosedBarConsumer,ConsumptionBudget
from platforms.trading_hub.application.consumer_replay_worker import ConsumerReplayWorker
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from apps.trading_service.strategy_routing import build_paper_routing


async def main(once=False):
    from apps.market_gateway.config import MarketGatewaySettings
    MarketGatewaySettings.from_environment()
    database_url=resolve_database_url()
    repository=PostgresConsumerReplayRepository(database_url,consumer_name=os.getenv('PAPER_MATCHING_GROUP_ID','xuntradeagent-paper-matching-v1'))
    reader=ClickHouseMarketFactStore(os.getenv('CLICKHOUSE_URL','http://localhost:8123'),os.getenv('CLICKHOUSE_USER','xuntradeagent'),
        os.getenv('CLICKHOUSE_PASSWORD','xuntradeagent_dev_only'),connect_timeout=2,read_timeout=3,query_retries=0)
    matcher=PostgresPaperMatchingService(database_url)
    routing=build_paper_routing(reader,matcher.writer)
    worker=ConsumerReplayWorker(repository,lambda bound:ClosedBarConsumer(repository=bound,reader=reader,matcher=matcher,
        budget=ConsumptionBudget(max_wait_seconds=30,max_attempts=15,fact_timeout_seconds=3),router=routing.router if routing else None))
    async with AsyncExitStack() as cleanup:
        if routing:cleanup.push_async_callback(routing.close)
        cleanup.push_async_callback(repository.close);cleanup.push_async_callback(reader.close);cleanup.push_async_callback(matcher.close)
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker
            async def handle(grant):
                if grant['payload']['consumer_name']!=repository.consumer_name:raise ValueError('Replay consumer scope mismatch')
                await worker.run_once(grant['aggregate_id'])
                row=await repository.get_request(grant['aggregate_id'])
                return row['state'] not in {'QUEUED','RUNNING'}
            await KafkaDispatchWorker(database_url,('replay',),handle,scope_name=repository.consumer_name,
                capabilities={'paper_strategy_routing':bool(routing and routing.classic),'workflow_bundle_routing':bool(routing and routing.bundle)}).run(once=once)
            return
        health=await cleanup.enter_async_context(WorkerHeartbeat(database_url,'consumer-replay',scope_name=repository.consumer_name,
            capabilities={'paper_strategy_routing':bool(routing and routing.classic),'workflow_bundle_routing':bool(routing and routing.bundle)}))
        health.mark('READY')
        while True:
            try:
                result=await worker.run_once()
                health.mark('READY')
                if once:
                    return result
            except Exception as error:
                health.mark('DEGRADED',type(error).__name__)
                logging.getLogger(__name__).warning('Consumer replay worker will retry after %s',type(error).__name__)
                if once:
                    raise
                result=None
            await asyncio.sleep(0 if result else 1)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--once',action='store_true')
    arguments=parser.parse_args()
    result=asyncio.run(main(arguments.once))
    if arguments.once:
        print(json.dumps(result,ensure_ascii=False))
