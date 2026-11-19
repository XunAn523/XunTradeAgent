"""Sealed future data uses the common range/Kafka path and a separate snapshot."""
import json

from platforms.data_hub.adapters.repositories.postgres.range_delivery_repository import RangeDeliveryRepository
from platforms.data_hub.application.seeded_history import canonical_bar_from_row
from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.data_use import DataUse
from platforms.data_hub.domain.range_delivery import RangeRequest,content_identity
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.domain.future_holdout import future_spec


class FutureInputPending(ValueError):
    pass


class FutureHoldouts:
    def __init__(self,repository,snapshots):
        self.repository,self.snapshots=repository,snapshots
        self.ranges=RangeDeliveryRepository(repository.database_url)

    async def get(self,run_id):
        row=await (await self.repository.pool()).fetchrow('select * from workflow.future_inputs where run_id=$1::uuid',run_id)
        if row is None:return None
        result=dict(row)
        for field in ('spec','manifest'):
            value=decoded(row[field]);result[field]=value
            if value is not None and canonical_hash(value)!=row[field+'_hash']:raise WorkflowConflict('Future input integrity check failed')
        for field in ('range_delivery_id','snapshot_id'):
            if result[field] is not None:result[field]=str(result[field])
        if result['manifest'] is not None:
            manifest=result['manifest']
            if (manifest['spec_hash']!=result['spec_hash'] or manifest['snapshot_id']!=result['snapshot_id']
                    or manifest['snapshot_hash']!=result['snapshot_hash'] or manifest['bundle_hash']!=result['spec']['bundle_hash']):
                raise WorkflowConflict('Future accepted manifest identity differs')
        return result

    async def _fence(self,c,context):
        await self.repository.fence(c,context['_lease']['dispatch_id'],context['_lease']['token'])
        run=await c.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
        if (run['stage']!='INDEPENDENT_VALIDATION' or run['generation']!=context['generation']
                or str(run['current_step_id'])!=context['step_id'] or run['state'] not in {'RUNNING','PAUSED'}):
            raise WorkflowConflict('Future input stage is no longer current')

    async def prepare(self,context,design,bundle_hash):
        """Metadata only: no future values are read before backtest admission."""
        await self.snapshots.authorize(design['snapshot_id'],DataUse.BACKTEST)
        pool=await self.repository.pool();saved=await self.get(context['run_id'])
        if saved is None:
            snapshot,known=await self.snapshots.read_rows(design['snapshot_id'],DataUse.FACTOR)
            if snapshot['snapshot_hash']!=design['snapshot_hash']:raise WorkflowConflict('Future known prefix changed')
            async with pool.acquire() as c,c.transaction():
                await self._fence(c,context)
                reference=await c.fetchrow('''select cal.* from market.instrument_trading_specs s join market.market_calendars cal
                    on cal.calendar_id=s.market_calendar_id and cal.version=s.market_calendar_version
                    where s.instrument_id=$1 and s.effective_from<=clock_timestamp()
                    and (s.effective_to is null or s.effective_to>clock_timestamp())
                    order by s.effective_from desc limit 1''',context['request'].instrument_id)
                if reference is None:raise FutureInputPending('FUTURE_REVIEWED_CALENDAR_REQUIRED')
                calendar={'market_calendar_id':reference['calendar_id'],'version':reference['version'],'timezone':reference['timezone'],
                    'effective_from':reference['effective_from'].isoformat(),'effective_to':reference['effective_to'].isoformat() if reference['effective_to'] else None}
                sessions=await c.fetch('''select open_at,close_at,is_trading_day from market.market_calendar_sessions
                    where calendar_id=$1 and calendar_version=$2 order by trading_date,session_no limit 10001''',reference['calendar_id'],reference['version'])
                if len(sessions)>10000:raise FutureInputPending('FUTURE_CALENDAR_RESOURCE_LIMIT')
                selected_at=await c.fetchval('select created_at from workflow.strategy_selections where run_id=$1::uuid',context['run_id'])
                if selected_at is None:raise WorkflowConflict('Future input requires a fixed strategy selection')
                try:spec=future_spec(design,known,calendar,sessions,selected_at=selected_at,bundle_hash=bundle_hash)
                except ValueError as error:raise FutureInputPending(str(error)) from error
                await c.execute('''insert into workflow.future_inputs(run_id,spec,spec_hash) values($1::uuid,$2::jsonb,$3)
                    on conflict(run_id) do nothing''',context['run_id'],json.dumps(spec),canonical_hash(spec))
            saved=await self.get(context['run_id'])
        spec=saved['spec']
        if spec['plan_hash']!=design['plan_hash'] or spec['bundle_hash']!=bundle_hash:raise WorkflowConflict('Future fixed dependencies differ')
        job=await self.ranges.request(RangeRequest.from_dict(spec['request']),'workflow-future:'+context['run_id'],context)
        if saved['range_delivery_id'] is None:
            async with pool.acquire() as c,c.transaction():
                await self._fence(c,context)
                await c.execute('update workflow.future_inputs set range_delivery_id=$2::uuid where run_id=$1::uuid and range_delivery_id is null',context['run_id'],job['delivery_id'])
        elif saved['range_delivery_id']!=job['delivery_id']:raise WorkflowConflict('Future range delivery differs')
        if job['state']!='READY':raise FutureInputPending(job['reason'] or 'FUTURE_DECLARED_RANGE_PENDING')
        if job['projection_state']!='READY':raise FutureInputPending('FUTURE_RANGE_PROJECTION_PENDING')
        await self.snapshots.authorize(job['snapshot_id'],DataUse.BACKTEST)
        if job['plan']['calendar']!=spec['calendar']:raise FutureInputPending('FUTURE_FROZEN_CALENDAR_CHANGED')
        return job

    async def input(self,context,design,known_snapshot,known):
        saved=await self.get(context['run_id'])
        if saved is None or saved['range_delivery_id'] is None:raise FutureInputPending('FUTURE_DECLARED_RANGE_PENDING')
        spec=saved['spec'];job=await self.ranges.get(saved['range_delivery_id'])
        if job is None or job['state']!='READY' or job['projection_state']!='READY':raise FutureInputPending('FUTURE_RANGE_PROJECTION_PENDING')
        if known_snapshot['snapshot_hash']!=spec['known_snapshot_hash'] or canonical_hash(known)!=spec['known_prefix_hash']:
            raise WorkflowConflict('Future known prefix identity changed')
        if saved['snapshot_id'] is None:
            future_snapshot,rows=await self.snapshots.read_rows(job['snapshot_id'],DataUse.BACKTEST)
            if (future_snapshot['snapshot_hash']!=job['manifest']['snapshot_hash'] or len(rows)!=59
                    or rows[0]['open_time']!=spec['first_future_open']
                    or content_identity(rows)!=job['manifest']['range']['content_hash']):raise WorkflowConflict('Future delivered values differ')
            combined=tuple(canonical_bar_from_row(row) for row in (*known,*rows))
            snapshot=await self.snapshots.create(SnapshotRequest(rows[0]['source']['provider_id'],rows[0]['instrument_id'],CanonicalTimeframe.D1,
                min_bars=len(combined),max_bars=len(combined),start_at=combined[0].open_time,end_at=combined[-1].open_time),
                idempotency_key='future-independent:'+context['run_id']+':'+saved['spec_hash'],
                frozen_history=HistoryRead(combined,{row.open_time.isoformat():row.revision for row in combined},
                    {'AVAILABLE':len(combined)},'SEALED_KNOWN_PREFIX_AND_VERIFIED_FUTURE_CH_RANGE'),allow_collection=False)
            snapshot,full=await self.snapshots.read_rows(snapshot['snapshot_id'],DataUse.BACKTEST)
            quality=await self.snapshots.read_quality_report(snapshot['snapshot_id'],DataUse.BACKTEST)
            if (canonical_hash(full[:len(known)])!=spec['known_prefix_hash'] or content_identity(full[len(known):])!=content_identity(rows)
                    or quality['quality_summary']!={'AVAILABLE':len(full)}):raise WorkflowConflict('Future combined snapshot differs')
            calendar=snapshot['provenance']['calendar']
            if calendar['market_calendar_id']!=spec['calendar']['market_calendar_id'] or calendar['version']!=spec['calendar']['version']:
                raise FutureInputPending('FUTURE_FROZEN_CALENDAR_CHANGED')
            manifest={'version':'workflow-future-independent-input-v1','spec_hash':saved['spec_hash'],
                'known_prefix_hash':spec['known_prefix_hash'],'future_range_manifest_hash':job['manifest_hash'],
                'snapshot_id':snapshot['snapshot_id'],'snapshot_hash':snapshot['snapshot_hash'],'row_count':len(full),
                'bundle_hash':spec['bundle_hash'],'scope':'SYNTHETIC_TECHNICAL_ONLY','real_alpha_qualified':False,'live_qualified':False}
            manifest['clock_evidence']=spec['clock_evidence']
            async with (await self.repository.pool()).acquire() as c,c.transaction():
                await self._fence(c,context)
                await c.execute('''update workflow.future_inputs set snapshot_id=$2::uuid,snapshot_hash=$3,manifest=$4::jsonb,manifest_hash=$5
                    where run_id=$1::uuid and snapshot_id is null''',context['run_id'],snapshot['snapshot_id'],snapshot['snapshot_hash'],json.dumps(manifest),canonical_hash(manifest))
            saved=await self.get(context['run_id'])
        snapshot,full=await self.snapshots.read_rows(saved['snapshot_id'],DataUse.BACKTEST)
        if (snapshot['snapshot_hash']!=saved['snapshot_hash'] or len(full)!=design['plan']['segments']['holdout']['stop']+1
                or canonical_hash(full[:len(known)])!=spec['known_prefix_hash']
                or content_identity(full[len(known):])!=job['manifest']['range']['content_hash']):raise WorkflowConflict('Future accepted input changed')
        return full

    async def close(self):await self.ranges.close()


async def release_reviewed_future_designs(repository):
    """A metadata scheduler publishes Kafka work; it never reads future values."""
    rows=await (await repository.pool()).fetch('''select r.run_id,r.generation from workflow.runs r
        join workflow.study_designs d using(run_id)
        join lateral(select s.market_calendar_id,s.market_calendar_version from market.instrument_trading_specs s
            where s.instrument_id=r.request->>'instrument_id' and s.effective_from<=clock_timestamp()
            and (s.effective_to is null or s.effective_to>clock_timestamp()) order by s.effective_from desc limit 1) s on true
        where r.stage='INDEPENDENT_VALIDATION' and r.state='WAITING' and r.reason='FUTURE_REVIEWED_CALENDAR_REQUIRED'
        and d.plan?'future_holdout' and not exists(select 1 from workflow.future_inputs f where f.run_id=r.run_id)
        and (select count(*) from (select 1 from market.market_calendar_sessions c where c.calendar_id=s.market_calendar_id
            and c.calendar_version=s.market_calendar_version and c.is_trading_day
            and c.open_at>greatest((d.plan#>>'{future_holdout,declared_at}')::timestamptz,
                (d.plan#>>'{future_holdout,known_last_close}')::timestamptz) order by c.open_at limit 59) available)=59
        order by r.updated_at limit 100''')
    for row in rows:await repository.control(str(row['run_id']),'resume',expected_wait=(row['generation'],'INDEPENDENT_VALIDATION'))
    return len(rows)
