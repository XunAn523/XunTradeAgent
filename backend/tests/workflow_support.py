"""Owned synthetic technical inputs; never a fixture for real-market qualification."""
from types import SimpleNamespace
import asyncio

import asyncpg

from platforms.data_hub.application.snapshot_service import DatasetSnapshotService,SnapshotRequest
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import Stage,WorkflowRequest
from scripts.synthetic_paper_feed import initialize,closed_bars
from tests.integration.test_quant_workflow_repository import grant


async def synthetic_study(database_url,path,*,key='owned-technical-study'):
    connection=await asyncpg.connect(database_url)
    try:
        await initialize(connection)
        bars=closed_bars(await connection.fetchval('select clock_timestamp()'))[-300:]
    finally:await connection.close()
    snapshots=DatasetSnapshotService(database_url=database_url,artifact_store=FilesystemArtifactStore(path),query_bars=None,history_reader=None)
    repo=WorkflowRepository(database_url)
    try:
        history=HistoryRead(bars,{bar.open_time.isoformat():bar.revision for bar in bars},{'AVAILABLE':len(bars)},'CONTROLLED_OWNED_SYNTHETIC_FIXTURE')
        from platforms.data_hub.domain.data_use import DataUseDeniedError
        for attempt in range(20):
            try:
                snapshot=await snapshots.create(SnapshotRequest('parquet_replay','EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,min_bars=300,max_bars=300),idempotency_key=key,frozen_history=history)
                break
            except DataUseDeniedError as error:
                if error.details.get('reason')!='PROFILE_EXPIRED_OR_NOT_EFFECTIVE' or attempt==19:raise
                # A newly created owned profile may precede a coarser lab clock.
                # Wait for real authority time; retain all normal permission checks.
                await asyncio.sleep(.05)
        run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',snapshot_id=snapshot['snapshot_id'],mode='synthetic_paper'),key)
        handlers={Stage.DATA_CHECK:DataDeliveryService(repo,snapshots).execute,Stage.RESEARCH_DESIGN:StudyDesignService(repo,snapshots).execute}
        for expected in ('RESEARCH_DESIGN','FACTOR_SEARCH'):
            current=await grant(repo,run['run_id'])
            assert current is not None,{key:(await repo.get_run(run['run_id']))[key] for key in ('stage','state','reason')}
            await WorkflowWorker(repo,handlers).execute(current)
            await repo.finish(str(current['dispatch_id']),str(current['lease_token']),completed=True)
            after=await repo.get_run(run['run_id'])
            assert after['stage']==expected,{key:after[key] for key in ('stage','state','reason')}
        assert (await repo.get_run(run['run_id']))['stage']=='FACTOR_SEARCH'
        return SimpleNamespace(repo=repo,snapshots=snapshots,run=run,bars=bars)
    except BaseException:
        await repo.close();await snapshots.close();raise


class FixtureProposalProvider:
    origin='DETERMINISTIC_FIXTURE'
    provider_id='controlled-fixture'
    model='fixture-model'
    configuration_hash='f'*64

    def __init__(self):self.calls=0

    async def generate(self,prompt):
        self.calls+=1
        return {'usage':{'prompt_tokens':100,'completion_tokens':200}},self.proposals()

    @staticmethod
    def proposals():
        return {'proposals':[
            {'role':role,'name':role+' momentum','hypothesis':'Controlled technical hypothesis','formula':formula}
            for role,formula in [('ENTRY','ctx.close(0) / ctx.sma(10) - 1'),('EXIT','ctx.close(0) / ctx.sma(5) - 1'),
                ('TAKE_PROFIT','ctx.rsi(14) / 100'),('STOP_LOSS','ctx.atr(14) / ctx.close(0)')]]}
