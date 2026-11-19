"""Worker composition for fixed strategy evaluation; no search worker is started."""
from dataclasses import dataclass,field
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
    router:object
    classic:bool=True
    bundle:bool=False
    extra:list=field(default_factory=list)

    async def close(self):
        if self.classic:
            router=self.router.routers['classic'] if isinstance(self.router,CompositePaperRouter) else self.router
            await router.bindings.close()
            await router.bindings.authoring.close()
            await router.snapshots.close()
            await router.library.artifacts.close()
            await router.library.repository.close()
        for resource in self.extra:await resource.close()


class CompositePaperRouter:
    def __init__(self,**routers):self.routers=routers

    async def prepare(self,bar):
        result={name:await router.prepare(bar) for name,router in self.routers.items()}
        return result if any(value is not None for value in result.values()) else None

    async def route(self,connection,prepared,bar):
        if prepared is None:return None
        result={}
        for name,router in self.routers.items():
            value=prepared.get(name)
            if value is not None:value={**value,**{key:prepared.get(key) for key in ('source_event_id','correlation_id')}}
            result[name]=await router.route(connection,value,bar)
        return {'state':'PROCESSED','routes':result,'additional_matched_count':sum((value or {}).get('additional_matched_count',0) for value in result.values())}


def build_paper_routing(reader,writer):
    switch=os.getenv('PAPER_STRATEGY_ROUTING_ENABLED','0').casefold()
    if switch not in {'0','1','true','false'}:raise ValueError('PAPER_STRATEGY_ROUTING_ENABLED must be 0 or 1')
    from apps.workflow_service.bootstrap import paper_enabled
    bundle=paper_enabled()
    classic=switch in {'1','true'}
    if not classic and not bundle:return None
    settings=MvpResearchSettings.from_environment()
    if (settings.backend!='postgres' or os.getenv('TRADING_STATE_BACKEND','memory').casefold()!='postgres'
            or os.getenv('STRATEGY_STATE_BACKEND',settings.backend).casefold()!='postgres'):
        raise ValueError('Automatic Paper routing requires PostgreSQL strategy/research/trading backends')
    store=build_artifact_store(settings)
    extra=[];routers={}
    if bundle:
        from platforms.workflow_hub.adapters.repository import WorkflowRepository
        from platforms.workflow_hub.application.paper_router import BundlePaperRouter
        workflow=WorkflowRepository(settings.database_url)
        bundle_snapshots=DatasetSnapshotService(database_url=settings.database_url,artifact_store=store,query_bars=None,history_reader=reader)
        routers['bundle']=BundlePaperRouter(workflow,bundle_snapshots,reader,writer)
        extra.extend([workflow,bundle_snapshots])
    if not classic:return PaperRoutingRuntime(CompositePaperRouter(**routers),False,True,extra)
    snapshots=DatasetSnapshotService(database_url=settings.database_url,artifact_store=store,query_bars=None,history_reader=reader)
    repository=PostgresMiningRepository(settings.database_url)
    library=FactorLibrary(repository,MiningArtifacts(settings.database_url,store),snapshots)
    authoring=PostgresUserStrategyAuthoringService(settings.database_url,factor_library=library)
    bindings=PaperStrategyBindings(settings.database_url,authoring=authoring,snapshots=snapshots,factor_library=library,enabled=True)
    router=PaperStrategyRouter(bindings=bindings,snapshots=snapshots,factor_library=library,reader=reader,writer=writer)
    if bundle:routers['classic']=router;router=CompositePaperRouter(**routers)
    return PaperRoutingRuntime(router,True,bundle,extra)
