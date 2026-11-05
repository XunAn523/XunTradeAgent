"""Bounded IO preparation or credential-free registered replay calculation."""
import argparse
import asyncio
from pathlib import Path
from zoneinfo import ZoneInfo

from apps.factor_mining_service.compute import measured_usage
from platforms.factor_hub.adapters.phase_capabilities import compute_capabilities, read_packet, write_packet
from platforms.trading_hub.application.backtest_compute import compute_backtest


async def prepare(payload):
    import asyncpg
    from apps.mvp_service.bootstrap import build_artifact_store
    from apps.mvp_service.config import MvpResearchSettings
    from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
    from platforms.factor_hub.adapters.mining_artifacts import MiningArtifacts
    from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository
    from platforms.factor_hub.application.factor_library import FactorLibrary
    from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
    from platforms.trading_hub.application.backtest_preparation import prepare_backtest
    from platforms.trading_hub.domain.backtest_contracts import BacktestRequest
    settings = MvpResearchSettings.from_environment()
    store = build_artifact_store(settings)
    snapshots = DatasetSnapshotService(database_url=settings.database_url,artifact_store=store,query_bars=None,history_reader=None)
    repository = PostgresMiningRepository(settings.database_url)
    artifacts = MiningArtifacts(settings.database_url,store)
    library = FactorLibrary(repository,artifacts,snapshots)
    authoring = PostgresUserStrategyAuthoringService(settings.database_url,factor_library=library)
    connection = await asyncpg.connect(settings.database_url,timeout=5,command_timeout=5)
    try:
        return await prepare_backtest(BacktestRequest.model_validate(payload["request"]),snapshots=snapshots,
            library=library,authoring=authoring,connection=connection)
    finally:
        await connection.close()
        await authoring.close()
        await repository.close()
        await artifacts.close()
        await snapshots.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--role",choices=("prepare","compute"),required=True)
    parser.add_argument("--input",type=Path,required=True)
    parser.add_argument("--input-sha256",required=True)
    parser.add_argument("--directory",type=Path,required=True)
    args = parser.parse_args()
    role = "backtest."+args.role
    packet = read_packet(args.input,role=role,expected_hash=args.input_sha256,max_bytes=32*1024**2)
    ZoneInfo("Asia/Shanghai")
    output = args.directory/"result.json"
    from platforms.data_hub.domain.data_use import DataUseDeniedError
    try:
        if args.role == "prepare":
            result = asyncio.run(prepare(packet["payload"]))
        else:
            with compute_capabilities(read_paths=(),write_paths=()):
                result = compute_backtest(packet["payload"])
        value = {"result":result}
    except (ValueError,DataUseDeniedError) as exc:
        budget = str(exc) == "STRATEGY_OPERATION_BUDGET_EXCEEDED"
        value = {"error":{"state":"BUDGET_EXHAUSTED" if budget else "FAILED",
            "reason":"STRATEGY_OPERATION_BUDGET_EXCEEDED" if budget else
                "DATA_USE_DENIED" if isinstance(exc,DataUseDeniedError) else "BACKTEST_INPUT_OR_REPRODUCTION_REJECTED"}}
    write_packet(output,role=role,run_id=packet["run_id"],request_hash=packet["request_hash"],payload={**value,"usage":measured_usage()})


if __name__ == "__main__":
    main()
