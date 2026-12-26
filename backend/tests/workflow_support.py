"""Owned synthetic technical inputs; never a fixture for real-market qualification."""
from types import SimpleNamespace
import asyncio
from pathlib import Path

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


async def restrict_future_calendar(pool, instrument):
    """Private DB only. Exercise missing metadata independently of the shipped year."""
    from scripts.register_sse_calendar import reference_calendar
    ref = reference_calendar()
    async with pool.acquire() as c, c.transaction():
        await c.execute("""insert into market.market_calendars(calendar_id,version,timezone,source,effective_from,effective_to)
            values('TEST.WINDOW','short','Asia/Shanghai','CONTROLLED_SHORT','2025-01-01',$1)""", ref['effective_to'])
        await c.execute("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,
                session_no,open_at,close_at,is_trading_day,breaks)
            select 'TEST.WINDOW','short',trading_date,session_no,open_at,close_at,is_trading_day,breaks
            from market.market_calendar_sessions where calendar_id=$1 and calendar_version=$2
            and (not is_trading_day or open_at<=clock_timestamp())""",ref['calendar_id'],ref['version'])
        await c.execute("""insert into market.instrument_trading_specs(instrument_id,spec_version,effective_from,quantity_unit,
            quantity_increment,min_quantity,price_increment,contract_multiplier,market_calendar_id,market_calendar_version)
            values($1,'SHORT_WINDOW',clock_timestamp(),'SHARE',100,100,.01,1,'TEST.WINDOW','short')""",instrument)


class DiagnosedFixtureDelivery(DataDeliveryService):
    """Keep owned-fixture validation codes when the production gate stays waiting."""
    validation_error=None

    async def _check(self,*args,**kwargs):
        try:return await super()._check(*args,**kwargs)
        except ValueError as error:
            self.validation_error=str(error)
            raise


async def synthetic_study(database_url,path,*,key='owned-technical-study',mode='synthetic_paper',instrument_id='EQUITY:CN.SSE:600519'):
    connection=await asyncpg.connect(database_url)
    try:
        # Match the existing F1 fixture's explicit, stable test authorization.
        # This owned test DB is not historical PIT or elapsed Paper evidence.
        from platforms.data_hub.application.data_policy import resolve_profile
        async with connection.transaction():
            profile=await resolve_profile(connection,'parquet_replay','EQUITY')
            await connection.execute("update market.data_profiles set effective_from='2025-01-01T00:00:00+00:00' where data_profile_id=$1::uuid",profile['data_profile_id'])
        await initialize(connection)
        if instrument_id!='EQUITY:CN.SSE:600519':
            from platforms.data_hub.application.owned_synthetic_history import ensure_metadata
            await ensure_metadata(connection,instrument_id)
        # Like the F1/profile fixtures, this owned historical fixture has an
        # explicit stable business-effective boundary. This is not registration
        # time, PIT proof, or an elapsed Paper observation. Production registration
        # continues to use its actual clock without this test-only assignment.
        await connection.execute("""update market.instrument_trading_specs set effective_from='2025-01-01T00:00:00+00:00'
            where instrument_id=$1 and spec_version like 'sse-ordinary-daily-v1:%'""",instrument_id)
        bars=closed_bars(await connection.fetchval('select clock_timestamp()'),instrument_id=instrument_id)[-300:]
    finally:await connection.close()
    snapshots=DatasetSnapshotService(database_url=database_url,artifact_store=FilesystemArtifactStore(path),query_bars=None,history_reader=None)
    repo=WorkflowRepository(database_url)
    try:
        history=HistoryRead(bars,{bar.open_time.isoformat():bar.revision for bar in bars},{'AVAILABLE':len(bars)},'CONTROLLED_OWNED_SYNTHETIC_FIXTURE')
        from platforms.data_hub.domain.data_use import DataUse,DataUseDeniedError
        for attempt in range(20):
            try:
                snapshot=await snapshots.create(SnapshotRequest('parquet_replay',instrument_id,CanonicalTimeframe.D1,min_bars=300,max_bars=300),idempotency_key=key,frozen_history=history)
                assert snapshot['provenance']['calendar'].get('spec_version','').startswith('sse-ordinary-daily-v1:'),{
                    'calendar':snapshot['provenance']['calendar'],
                    'current_specs':[dict(row) for row in await (await repo.pool()).fetch('''select spec_version,effective_from,
                        market_calendar_id,market_calendar_version,clock_timestamp() as observed_at from market.instrument_trading_specs
                        where instrument_id='EQUITY:CN.SSE:600519' order by effective_from desc''')]}
                break
            except DataUseDeniedError as error:
                if error.details.get('reason')!='PROFILE_EXPIRED_OR_NOT_EFFECTIVE' or attempt==19:raise
                # A newly created owned profile may precede a coarser lab clock.
                # Wait for real authority time; retain all normal permission checks.
                await asyncio.sleep(.05)
        run=await repo.create(WorkflowRequest(instrument_id=instrument_id,snapshot_id=snapshot['snapshot_id'],mode=mode),key)
        delivery=DiagnosedFixtureDelivery(repo,snapshots)
        handlers={Stage.DATA_CHECK:delivery.execute,Stage.RESEARCH_DESIGN:StudyDesignService(repo,snapshots).execute}
        for expected in ('RESEARCH_DESIGN','FACTOR_SEARCH'):
            for attempt in range(20):
                current=await grant(repo,run['run_id'])
                assert current is not None,{key:(await repo.get_run(run['run_id']))[key] for key in ('stage','state','reason')}
                await WorkflowWorker(repo,handlers).execute(current)
                await repo.finish(str(current['dispatch_id']),str(current['lease_token']),completed=True)
                after=await repo.get_run(run['run_id'])
                if after['stage']==expected:break
                assert after['reason']=='DATA_PERMISSION_DENIED' and attempt<19,{
                    **{key:after[key] for key in ('stage','state','reason')},'fixture_validation_error':delivery.validation_error}
                await asyncio.sleep(.05)
                try:await snapshots.authorize(snapshot['snapshot_id'],DataUse.FACTOR)
                except DataUseDeniedError as error:
                    if error.details.get('reason')!='PROFILE_EXPIRED_OR_NOT_EFFECTIVE':raise
                await repo.control(run['run_id'],'resume')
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


from contextlib import asynccontextmanager


@asynccontextmanager
async def technical_pipeline(database_url,path,provider=None,*,mode='synthetic_paper',instrument_id='EQUITY:CN.SSE:600519'):
    from platforms.workflow_hub.application.model_proposals import ProposalService
    from platforms.workflow_hub.application.combinations import CombinationService
    from platforms.workflow_hub.application.bundle_research import BundleResearchService
    from platforms.workflow_hub.application.research_feedback import ResearchFeedbackService
    from platforms.workflow_hub.application.dependencies import DependencyNotifications
    from platforms.workflow_hub.adapters.research_results import ResearchResults
    from platforms.workflow_hub.application.independent_validation import IndependentValidationService
    from platforms.workflow_hub.application.paper_admission import BundlePaperAdmission
    from platforms.workflow_hub.application.paper_runtime import BundlePaperRuntime
    fixture=await synthetic_study(database_url,path/'snapshots',mode=mode,instrument_id=instrument_id)
    fixture.provider=provider or FixtureProposalProvider()
    fixture.proposals=ProposalService(fixture.repo,fixture.snapshots,fixture.provider)
    fixture.combinations=CombinationService(fixture.repo,fixture.snapshots)
    fixture.research=BundleResearchService(fixture.repo,fixture.snapshots)
    fixture.feedback=ResearchFeedbackService(fixture.repo,fixture.snapshots)
    fixture.results=ResearchResults(fixture.repo)
    fixture.independent=IndependentValidationService(fixture.repo,fixture.snapshots)
    fixture.admission=BundlePaperAdmission(fixture.repo,fixture.snapshots)
    fixture.paper_runtime=BundlePaperRuntime(fixture.repo,fixture.snapshots)
    fixture.stage_handlers={Stage.FACTOR_SEARCH:fixture.proposals.stage,Stage.COMBINATION:fixture.combinations.execute,
        Stage.ASSEMBLY_BACKTEST:fixture.research.execute,Stage.ATTRIBUTION:fixture.feedback.execute,
        Stage.INDEPENDENT_VALIDATION:fixture.independent.execute,Stage.PAPER_ADMISSION:fixture.admission.execute,
        Stage.PAPER_RUNNING:fixture.paper_runtime.execute}
    fixture.handlers={'workflow':WorkflowWorker(fixture.repo,fixture.stage_handlers).execute,
        'model-proposal':fixture.proposals.execute,'projection':fixture.results.analytics.project,
        'workflow-wake':DependencyNotifications(fixture.repo).execute}
    try:
        await fixture.proposals.authorize(fixture.run['run_id'],'USER_CONTROLLED_PIPELINE_BUDGET',10)
        yield fixture
    finally:
        await fixture.results.close();await fixture.feedback.close();await fixture.research.close()
        await fixture.independent.close()
        await fixture.admission.close()
        await fixture.paper_runtime.close()
        await fixture.combinations.close();await fixture.snapshots.close();await fixture.repo.close()


async def pump_until(fixture,stage,*,generation=0,seconds=120):
    """Controlled test driver, actual PG Outbox/Kafka and independently dispatched kinds."""
    import traceback
    from tests.integration.test_kafka_dispatch import kafka_delivery
    loop=asyncio.get_running_loop();deadline=loop.time()+seconds
    while loop.time()<deadline:
        current=await fixture.repo.get_run(fixture.run['run_id'])
        if current['stage']==stage and current['generation']==generation:return current
        if stage=='PAPER_RUNNING' and current['stage']==stage and generation is None:
            # Refinement may replace generation zero. Only accept the generation
            # actually admitted and bound to this run's active Paper account.
            bound=await (await fixture.repo.pool()).fetchval('''
                select b.generation from workflow.paper_bindings p
                join workflow.strategy_bundles b on b.bundle_id=p.bundle_id and b.run_id=p.run_id
                where p.run_id=$1::uuid and p.state='ACTIVE'
            ''',fixture.run['run_id'])
            assert bound is not None and bound==current['generation']
            return current
        if current['state'] in {'NO_QUALIFIED_CANDIDATE','BUDGET_EXHAUSTED','CANCELLED','FAILED','COMPLETED'}:
            raise AssertionError({key:current[key] for key in ('stage','state','reason','generation')})
        await fixture.repo.recover_due()
        row=await (await fixture.repo.pool()).fetchrow("""select * from core.dispatch_tasks where state in ('PENDING','WAITING')
            and eligible_at<=clock_timestamp() and kind=any($1::text[]) order by created_at,dispatch_id limit 1""",list(fixture.handlers))
        if row is None:await asyncio.sleep(.05);continue
        errors=[]
        async def guarded(grant):
            try:return await fixture.handlers[row['kind']](grant)
            except Exception as error:
                errors.append({'class':type(error).__name__,'frames':[(Path(frame.filename).name,frame.lineno) for frame in traceback.extract_tb(error.__traceback__)]})
                raise
        worker,_=await kafka_delivery(fixture.repo.database_url,row['kind'],str(row['dispatch_id']),guarded)
        await worker.repository.close()
        assert not errors,errors
    current=await fixture.repo.get_run(fixture.run['run_id'])
    queues=await (await fixture.repo.pool()).fetch('select kind,state,count(*) as count from core.dispatch_tasks group by kind,state')
    raise AssertionError({'reason':'CONTROLLED_PIPELINE_WALL_CLOCK_BUDGET',
        'run':{key:current[key] for key in ('stage','state','reason','generation','stage_attempts')},'queues':[dict(row) for row in queues]})
