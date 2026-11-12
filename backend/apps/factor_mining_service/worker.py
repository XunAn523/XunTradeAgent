"""Run with: python -m apps.factor_mining_service.worker [--once]."""
import argparse
import asyncio
import os
from pathlib import Path

from apps.market_gateway.config import MarketGatewaySettings
from apps.mvp_service.bootstrap import build_artifact_store
from apps.mvp_service.config import MvpResearchSettings
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.factor_hub.adapters.mining_artifacts import MiningArtifacts
from platforms.factor_hub.adapters.phase_capabilities import compute_environment
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository
from platforms.factor_hub.application.mining_worker import MiningWorker
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat


def preparation_environment(settings):
    allowed={"CATALOG_BACKEND","WATCHLIST_BACKEND","MARKET_CACHE_BACKEND","REDIS_URL","MARKET_FACT_STORE",
        "CLICKHOUSE_URL","CLICKHOUSE_USER","CLICKHOUSE_PASSWORD","MARKET_INGESTION_BACKEND",
        "PROVIDER_RATE_PER_SECOND","PROVIDER_BURST","PROVIDER_MAX_INFLIGHT","PROVIDER_FAILURE_THRESHOLD","PROVIDER_CIRCUIT_BREAK_SECONDS"}
    environment=compute_environment()
    allowed.update({'XUNTRADE_STACK_PROFILE','EXECUTION_MODE','TASK_DISPATCH_BACKEND','REDIS_COORDINATION_URL',
        'AGENT_RUN_BACKEND','STRATEGY_STATE_BACKEND','TRADING_STATE_BACKEND','EVENT_PUBLISHING_ENABLED','KAFKA_BOOTSTRAP_SERVERS'})
    environment.update({key:value for key,value in os.environ.items() if key in allowed})
    environment.update(DATABASE_URL=settings.database_url,MVP_RESEARCH_BACKEND="postgres",ARTIFACT_STORE=settings.artifact_store,
        ARTIFACT_LOCAL_DIR=str(settings.artifact_local_dir.resolve()),S3_ENDPOINT_URL=settings.s3_endpoint_url or "",
        S3_BUCKET=settings.s3_bucket,S3_ACCESS_KEY=settings.s3_access_key,S3_SECRET_KEY=settings.s3_secret_key)
    return environment


async def run(once=False):
    # Resolve explicit local runtime configuration once in the orchestration process.
    MarketGatewaySettings.from_environment()
    settings=MvpResearchSettings.from_environment()
    switch=os.getenv("FACTOR_MINING_ENABLED","0").casefold()
    if switch not in {"0","1","true","false"}:
        raise ValueError("FACTOR_MINING_ENABLED must be 0 or 1")
    if switch in {"0","false"} or settings.backend!="postgres":
        raise ValueError("factor mining worker requires FACTOR_MINING_ENABLED=1 and PostgreSQL")
    store=build_artifact_store(settings)
    repository=PostgresMiningRepository(settings.database_url)
    artifacts=MiningArtifacts(settings.database_url,store)
    snapshots=DatasetSnapshotService(database_url=settings.database_url,artifact_store=store,query_bars=None,history_reader=None)
    worker=MiningWorker(repository=repository,artifacts=artifacts,snapshots=snapshots,
        preparation_environment=preparation_environment(settings),directory=Path(__file__).resolve().parents[2]/"var/factor_mining",enabled=True)
    try:
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker
            async def handle(grant):
                run_id=grant['aggregate_id']
                row=await repository.get(run_id)
                if row is None:raise ValueError('Mining dispatch target is missing')
                if row['state'] not in {'SUCCEEDED','FAILED','CANCELLED','BUDGET_EXHAUSTED'}:await worker.run_once(run_id)
                row=await repository.get(run_id)
                return row['state'] in {'SUCCEEDED','FAILED','CANCELLED','BUDGET_EXHAUSTED'}
            await KafkaDispatchWorker(settings.database_url,('mining',),handle).run(once=once)
            return
        async with WorkerHeartbeat(settings.database_url,'factor-mining') as health:
            health.mark('READY')
            while True:
                worked=await worker.run_once()
                if once:
                    return
                if not worked:
                    await asyncio.sleep(0.5)
    finally:
        await repository.close()
        await artifacts.close()
        await snapshots.close()


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--once",action="store_true")
    asyncio.run(run(parser.parse_args().once))
