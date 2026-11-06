"""Worker composition for fixed strategy evaluation; no search worker is started."""
from dataclasses import dataclass
import os

from apps.mvp_service.config import MvpResearchSettings
from apps.mvp_service.bootstrap import build_artifact_store
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository
from platforms.factor_hub.adapters.mining_artifacts import MiningArtifacts
from platforms.factor_hub.application.factor_library import FactorLibrary
from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
from platforms.trading_hub.application.paper_strategy_bindings import PaperStrategyBindings
from platforms.trading_hub.application.paper_strategy_router import PaperStrategyRouter


@dataclass
class PaperRoutingRuntime:
    router:PaperStrategyRouter

    async def close(self):
        await self.router.bindings.close()
        await self.router.bindings.authoring.close()
        await self.router.snapshots.close()
        await self.router.library.artifacts.close()
        await self.router.library.repository.close()


def build_paper_routing(reader,writer):
    switch=os.getenv('PAPER_STRATEGY_ROUTING_ENABLED','0').casefold()
    if switch not in {'0','1','true','false'}:raise ValueError('PAPER_STRATEGY_ROUTING_ENABLED must be 0 or 1')
    if switch in {'0','false'}:return None
    settings=MvpResearchSettings.from_environment()
    if (settings.backend!='postgres' or os.getenv('TRADING_STATE_BACKEND','memory').casefold()!='postgres'
            or os.getenv('STRATEGY_STATE_BACKEND',settings.backend).casefold()!='postgres'):
        raise ValueError('Automatic Paper routing requires PostgreSQL strategy/research/trading backends')
    store=build_artifact_store(settings)
    snapshots=DatasetSnapshotService(database_url=settings.database_url,artifact_store=store,query_bars=None,history_reader=reader)
    repository=PostgresMiningRepository(settings.database_url)
    library=FactorLibrary(repository,MiningArtifacts(settings.database_url,store),snapshots)
    authoring=PostgresUserStrategyAuthoringService(settings.database_url,factor_library=library)
    bindings=PaperStrategyBindings(settings.database_url,authoring=authoring,snapshots=snapshots,factor_library=library,enabled=True)
    return PaperRoutingRuntime(PaperStrategyRouter(bindings=bindings,snapshots=snapshots,factor_library=library,reader=reader,writer=writer))
