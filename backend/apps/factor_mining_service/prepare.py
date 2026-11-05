"""Bounded data preparation process; service credentials never reach compute."""
import argparse
import asyncio
from pathlib import Path

from apps.market_gateway.bootstrap import build_services
from apps.mvp_service.bootstrap import build_artifact_store
from apps.mvp_service.config import MvpResearchSettings
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.factor_hub.adapters.phase_capabilities import read_packet,write_packet
from platforms.factor_hub.application.mining_preparation import prepare_input
from platforms.factor_hub.domain.mining_contracts import MiningRequest


async def prepare(packet):
    import asyncpg
    request=MiningRequest.model_validate(packet["payload"]["request"])
    settings=MvpResearchSettings.from_environment()
    market=build_services() if request.source and not packet["payload"].get("snapshot_id") else None
    snapshots=DatasetSnapshotService(database_url=settings.database_url,artifact_store=build_artifact_store(settings),
        query_bars=market.query_bars if market else None,history_reader=market.history_reader if market else None)
    connection=await asyncpg.connect(settings.database_url,timeout=5)
    try:
        return await prepare_input(request,snapshots=snapshots,connection=connection,snapshot_id=packet["payload"].get("snapshot_id"))
    finally:
        await connection.close()
        await snapshots.close()
        if market:
            await market.close()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--input",type=Path,required=True)
    parser.add_argument("--input-sha256",required=True)
    parser.add_argument("--directory",type=Path,required=True)
    arguments=parser.parse_args()
    packet=read_packet(arguments.input,role="prepare",expected_hash=arguments.input_sha256)
    result=asyncio.run(prepare(packet))
    from apps.factor_mining_service.compute import measured_usage
    write_packet(arguments.directory/"result.json",role="prepare",run_id=packet["run_id"],request_hash=packet["request_hash"],
        payload={"result":result,"usage":measured_usage()})


if __name__=="__main__":
    main()
