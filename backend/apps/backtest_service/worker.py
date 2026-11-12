"""Run with python -m apps.backtest_service.worker [--once]."""
import argparse
import asyncio
import os
from pathlib import Path

from apps.market_gateway.config import MarketGatewaySettings
from apps.mvp_service.config import MvpResearchSettings
from platforms.factor_hub.adapters.phase_capabilities import compute_environment
from platforms.trading_hub.adapters.backtest_repository import BacktestRepository
from platforms.trading_hub.application.backtest_worker import BacktestWorker
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat


def preparation_environment(settings):
    environment = compute_environment()
    allowed={'XUNTRADE_STACK_PROFILE','EXECUTION_MODE','TASK_DISPATCH_BACKEND','REDIS_URL','REDIS_COORDINATION_URL',
        'CATALOG_BACKEND','WATCHLIST_BACKEND','MARKET_CACHE_BACKEND','MARKET_FACT_STORE','MARKET_INGESTION_BACKEND',
        'CLICKHOUSE_URL','CLICKHOUSE_USER','CLICKHOUSE_PASSWORD','AGENT_RUN_BACKEND','STRATEGY_STATE_BACKEND',
        'TRADING_STATE_BACKEND','EVENT_PUBLISHING_ENABLED','KAFKA_BOOTSTRAP_SERVERS'}
    environment.update({key:value for key,value in os.environ.items() if key in allowed})
    environment.update(DATABASE_URL=settings.database_url,MVP_RESEARCH_BACKEND="postgres",ARTIFACT_STORE=settings.artifact_store,
        ARTIFACT_LOCAL_DIR=str(settings.artifact_local_dir.resolve()),S3_ENDPOINT_URL=settings.s3_endpoint_url or "",
        S3_BUCKET=settings.s3_bucket,S3_ACCESS_KEY=settings.s3_access_key,S3_SECRET_KEY=settings.s3_secret_key)
    return environment


async def run(once=False):
    MarketGatewaySettings.from_environment()
    settings = MvpResearchSettings.from_environment()
    if settings.backend != "postgres":
        raise ValueError("versioned backtest worker requires PostgreSQL")
    repository = BacktestRepository(settings.database_url)
    worker = BacktestWorker(repository,preparation_environment=preparation_environment(settings),
        directory=Path(__file__).resolve().parents[2]/"var/backtests")
    try:
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker
            async def handle(grant):
                run_id=grant['aggregate_id']
                row=await repository.get(run_id,include_report=False)
                if row is None:raise ValueError('Backtest dispatch target is missing')
                if row['state'] not in {'SUCCEEDED','FAILED','CANCELLED'}:await worker.run_once(run_id)
                row=await repository.get(run_id,include_report=False)
                return row['state'] in {'SUCCEEDED','FAILED','CANCELLED'}
            await KafkaDispatchWorker(settings.database_url,('backtest',),handle).run(once=once)
            return
        async with WorkerHeartbeat(settings.database_url,'versioned-backtest') as health:
            health.mark('READY')
            while True:
                worked = await worker.run_once()
                if once:
                    return
                if not worked:
                    await asyncio.sleep(.5)
    finally:
        await repository.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once",action="store_true")
    asyncio.run(run(parser.parse_args().once))
