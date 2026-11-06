"""Run with python -m apps.backtest_service.worker [--once]."""
import argparse
import asyncio
from pathlib import Path

from apps.market_gateway.config import MarketGatewaySettings
from apps.mvp_service.config import MvpResearchSettings
from platforms.factor_hub.adapters.phase_capabilities import compute_environment
from platforms.trading_hub.adapters.backtest_repository import BacktestRepository
from platforms.trading_hub.application.backtest_worker import BacktestWorker
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat


def preparation_environment(settings):
    environment = compute_environment()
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
