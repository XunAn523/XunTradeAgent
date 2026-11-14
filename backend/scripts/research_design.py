"""Preregister a fixed research prefix; submit only after unseen real dates exist."""
import argparse
import asyncio
import json
from pathlib import Path

from apps.market_gateway.config import MarketGatewaySettings
from apps.mvp_service.config import MvpResearchSettings
from apps.mvp_service.bootstrap import build_artifact_store
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository
from platforms.factor_hub.application.research_design import ResearchDesigns


async def run(args):
    MarketGatewaySettings.from_environment();settings=MvpResearchSettings.from_environment()
    repository=PostgresMiningRepository(settings.database_url)
    snapshots=DatasetSnapshotService(database_url=settings.database_url,artifact_store=build_artifact_store(settings),query_bars=None,history_reader=None)
    service=ResearchDesigns(repository,snapshots)
    try:
        if args.action=='register':
            if args.configuration.stat().st_size>64*1024:raise ValueError('Configuration exceeds its budget')
            return await service.register(args.snapshot_id,json.loads(args.configuration.read_text(encoding='utf-8')),args.key)
        if args.action=='submit':return await service.submit(args.design_id,args.snapshot_id)
        return await service.status(args.design_id)
    finally:await snapshots.close();await repository.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__);commands=parser.add_subparsers(dest='action',required=True)
    register=commands.add_parser('register');register.add_argument('--snapshot-id',required=True)
    register.add_argument('--configuration',type=Path,required=True);register.add_argument('--key',required=True)
    submit=commands.add_parser('submit');submit.add_argument('--design-id',required=True);submit.add_argument('--snapshot-id',required=True)
    status=commands.add_parser('status');status.add_argument('--design-id',required=True)
    try:print(json.dumps(asyncio.run(run(parser.parse_args())),ensure_ascii=False))
    except Exception as error:
        print(json.dumps({'state':'FAILED','error_class':type(error).__name__}));raise SystemExit(1) from None


if __name__=='__main__':main()
