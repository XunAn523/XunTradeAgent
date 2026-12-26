"""Controlled metadata notifications are not reviewed official future-day evidence."""
from datetime import timedelta
import json

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.application.future_holdout import release_reviewed_future_designs
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import Stage,WorkflowRequest
from platforms.workflow_hub.domain.study import future_study_plan
from scripts.register_sse_calendar import reference_calendar
from tests.integration.test_quant_workflow_repository import grant
from tests.workflow_support import synthetic_study, restrict_future_calendar


async def test_new_calendar_metadata_enqueues_only_unpaused_workflows_and_never_collects(fresh_database_url,tmp_path):
    f=await synthetic_study(fresh_database_url,tmp_path/'root');pool=await f.repo.pool()
    try:
        original=await DataDeliveryService(f.repo,None).get(f.run['run_id'])
        async def waiter(key,state):
            run=await f.repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',snapshot_id=original['snapshot_id']),key)
            service=DataDeliveryService(f.repo,f.snapshots)
            current=await grant(f.repo,run['run_id'])
            await WorkflowWorker(f.repo,{Stage.DATA_CHECK:service.execute}).execute(current)
            await f.repo.finish(str(current['dispatch_id']),str(current['lease_token']),completed=True)
            data=await service.get(run['run_id']);now=await pool.fetchval('select clock_timestamp()')
            plan=future_study_plan(300,declared_at=now.isoformat(),known_last_close=original['delivery']['end_at'])
            plan['future_holdout']['clock_evidence']='CONTROLLED_METADATA_NOTIFICATION_ONLY'
            async with pool.acquire() as c,c.transaction():
                await c.execute('''insert into workflow.study_designs(design_id,run_id,requirement_id,snapshot_id,snapshot_hash,scope,plan,plan_hash)
                    values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5,'SYNTHETIC_TECHNICAL',$6::jsonb,$7)''',new_uuid7(),run['run_id'],
                    data['requirement_id'],original['snapshot_id'],original['delivery']['snapshot_hash'],json.dumps(plan),canonical_hash(plan))
                await f.repo._new_step(c,run['run_id'],0,Stage.INDEPENDENT_VALIDATION,dispatch=False)
                await c.execute("update workflow.runs set state=$2,reason='FUTURE_REVIEWED_CALENDAR_REQUIRED' where run_id=$1::uuid",run['run_id'],state)
            return run
        waiting=await waiter('metadata-waiting','WAITING');paused=await waiter('metadata-paused','PAUSED')
        await restrict_future_calendar(pool,'EQUITY:CN.SSE:600519')
        assert await release_reviewed_future_designs(f.repo)==0
        ref=reference_calendar()
        # Deliberate test-only append, never installed in the retained activity.
        await pool.execute("""insert into market.market_calendars(calendar_id,version,timezone,source,effective_from,effective_to)
            values('CONTROLLED.FUTURE.METADATA','v1','Asia/Shanghai','CONTROLLED_NOTIFICATION_FIXTURE','2025-01-01',$1)""",ref['effective_to']+timedelta(days=100))
        await pool.execute('''insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,session_no,open_at,close_at,is_trading_day,breaks)
            select 'CONTROLLED.FUTURE.METADATA','v1',trading_date,session_no,open_at,close_at,is_trading_day,breaks
            from market.market_calendar_sessions where calendar_id=$1 and calendar_version=$2''',ref['calendar_id'],ref['version'])
        extra=[]
        for index in range(100):
            day=ref['effective_to']+timedelta(days=index)
            if day.weekday()<5:extra.append((day.date(),day.replace(hour=9,minute=30),day.replace(hour=15)))
        await pool.executemany("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,session_no,open_at,close_at,is_trading_day)
            values('CONTROLLED.FUTURE.METADATA','v1',$1,1,$2,$3,true)""",extra)
        await pool.execute("""insert into market.instrument_trading_specs(instrument_id,spec_version,effective_from,quantity_unit,
            quantity_increment,min_quantity,price_increment,contract_multiplier,market_calendar_id,market_calendar_version)
            values('EQUITY:CN.SSE:600519','CONTROLLED_METADATA_EXTENSION',clock_timestamp(),'SHARE',100,100,.01,1,'CONTROLLED.FUTURE.METADATA','v1')""")
        before=await pool.fetchval('select count(*) from core.dispatch_tasks')
        assert await release_reviewed_future_designs(f.repo)==1
        assert (await f.repo.get_run(waiting['run_id']))['state']=='QUEUED'
        assert (await f.repo.get_run(paused['run_id']))['state']=='PAUSED'
        assert await pool.fetchval('select count(*) from core.dispatch_tasks')==before+1
        assert await release_reviewed_future_designs(f.repo)==0
        assert await pool.fetchval('select count(*) from market.range_deliveries')==0
        assert await pool.fetchval('select count(*) from workflow.future_inputs')==0
        assert await pool.fetchval('select count(*) from trading.orders')==0
    finally:await f.repo.close();await f.snapshots.close()
