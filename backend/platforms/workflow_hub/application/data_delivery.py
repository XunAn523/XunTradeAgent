"""Reuses Data Hub authorization and frozen rows; clients cannot assert readiness."""
import json

from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.application.assess_frozen_input import assess_frozen_input
from platforms.data_hub.application.data_policy import authorize_source
from platforms.data_hub.application.market_data_collector import CollectionPriority
from platforms.data_hub.domain.market_query import BarQuery, CachePolicy
from platforms.data_hub.domain.data_use import DataUse, DataUseDeniedError
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.domain.range_delivery import RangeRequest
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.kernel.errors import DataHubError
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.domain.contracts import StageResult


class DataDeliveryService:
    def __init__(self, repository, snapshots, collector=None,*,ranges=None):
        self.repository,self.snapshots,self.collector,self.ranges=repository,snapshots,collector,ranges

    async def get(self, run_id):
        row=await (await self.repository.pool()).fetchrow('select * from workflow.data_requirements where run_id=$1::uuid',run_id)
        if row is None:return None
        delivery=decoded(row['delivery'])
        if delivery is not None and canonical_hash(delivery)!=row['delivery_hash']:
            raise WorkflowConflict('Data delivery integrity check failed')
        return {'requirement_id':str(row['requirement_id']),'state':row['state'],'reason':row['reason'],
                'range_delivery_id':str(row['range_delivery_id']) if row['range_delivery_id'] else None,
                'collection_dispatch_id':str(row['collection_dispatch_id']) if row['collection_dispatch_id'] else None,
                'snapshot_id':str(row['snapshot_id']) if row['snapshot_id'] else None,
                'delivery':delivery,'delivery_hash':row['delivery_hash']}

    async def _requirement(self, context):
        plan=context['request']
        material={'instrument_id':plan.instrument_id,'timeframe':plan.timeframe,'mode':plan.mode,
                  'snapshot_id':str(plan.snapshot_id) if plan.snapshot_id else None,
                  'source':plan.data_requirement.model_dump(mode='json') if plan.data_requirement else None}
        async with (await self.repository.pool()).acquire() as connection:
            async with connection.transaction():
                # The parent row serializes creation; the fixed request is only server-derived.
                await connection.fetchrow('select run_id from workflow.runs where run_id=$1::uuid for update',context['run_id'])
                await connection.execute("""insert into workflow.data_requirements(requirement_id,run_id,request_hash,request,state)
                    values($1::uuid,$2::uuid,$3,$4::jsonb,'REQUESTED') on conflict(run_id) do nothing""",
                    new_uuid7(),context['run_id'],canonical_hash(material),json.dumps(material))
        return await self.get(context['run_id'])

    async def execute(self, context):
        requirement=await self._requirement(context)
        plan=context['request'];source=plan.data_requirement
        snapshot_id=requirement['snapshot_id'] or (str(plan.snapshot_id) if plan.snapshot_id else None)
        range_receipt=None
        try:
            if snapshot_id is None:
                if source is None:
                    return await self._wait(context,'DATA_INPUT_REQUIRED')
                if plan.mode=='synthetic_paper' and source.provider_id!='parquet_replay':
                    return await self._wait(context,'OWNED_SYNTHETIC_SOURCE_REQUIRED')
                await authorize_source(self.repository.database_url,source.provider_id,'EQUITY',DataUse.FACTOR)
                if self.ranges is not None:
                    range_receipt=await self.ranges.request(RangeRequest(source.provider_id,plan.instrument_id,
                        source.min_bars,source.max_bars,source.start_at,source.end_at),
                        'workflow-data:'+requirement['requirement_id'],context)
                    await (await self.repository.pool()).execute('''update workflow.data_requirements
                        set range_delivery_id=$2::uuid,collection_dispatch_id=$3::uuid where run_id=$1::uuid''',
                        context['run_id'],range_receipt['delivery_id'],range_receipt['dispatch_id'])
                    if range_receipt['state']!='READY':
                        return await self._wait(context,range_receipt['reason'] or 'DATA_RANGE_DELIVERY_PENDING')
                    if range_receipt['projection_state']!='READY':
                        return await self._wait(context,'DATA_RANGE_PROJECTION_PENDING')
                    snapshot_id=range_receipt['snapshot_id']
                elif source.provider_id!='parquet_replay':
                    if self.collector is None:return await self._wait(context,'DATA_COLLECTOR_REQUIRED')
                    dispatch=await self.collector.request_bars(BarQuery(provider_id=source.provider_id,
                        instrument_id=plan.instrument_id,timeframe=CanonicalTimeframe.D1,limit=source.max_bars,
                        include_forming=False,cache_policy=CachePolicy.REFRESH),priority=CollectionPriority.BACKGROUND,
                        request_identity='workflow-data:'+requirement['requirement_id'])
                    await (await self.repository.pool()).execute('''update workflow.data_requirements set collection_dispatch_id=$2::uuid
                        where run_id=$1::uuid and (collection_dispatch_id is null or collection_dispatch_id=$2::uuid)''',context['run_id'],dispatch)
                if snapshot_id is None:
                    snapshot=await self.snapshots.create(SnapshotRequest(source.provider_id,plan.instrument_id,CanonicalTimeframe.D1,
                        min_bars=source.min_bars,max_bars=source.max_bars,start_at=source.start_at,end_at=source.end_at),
                        idempotency_key='workflow-data:'+requirement['requirement_id'],allow_collection=False)
                    snapshot_id=snapshot['snapshot_id']
            snapshot,rows=await self.snapshots.read_rows(snapshot_id,DataUse.FACTOR)
            quality=await self.snapshots.read_quality_report(snapshot_id,DataUse.FACTOR)
            if quality['quality_summary']!={'AVAILABLE':len(rows)}:
                raise ValueError('DATA_QUALITY_ARTIFACT_DIFFERS')
            delivery=await self._check(context,snapshot,rows)
            if range_receipt is not None:
                if range_receipt['manifest']['snapshot_hash']!=snapshot['snapshot_hash']:
                    raise ValueError('DATA_RANGE_SNAPSHOT_CHANGED')
                delivery.update(data_input_kind='D0_RANGE_DELIVERY',range_delivery_id=range_receipt['delivery_id'],
                    range_manifest_hash=range_receipt['manifest_hash'])
            if requirement['delivery'] is not None and requirement['delivery_hash']!=canonical_hash(delivery):
                # Rechecking current authority is separate from the original frozen receipt.
                if requirement['delivery']['snapshot_hash']!=delivery['snapshot_hash']:
                    raise ValueError('DATA_SNAPSHOT_IDENTITY_CHANGED')
                delivery=requirement['delivery']
            async with (await self.repository.pool()).acquire() as connection:
                await connection.execute("""update workflow.data_requirements set state='READY',reason=null,
                    snapshot_id=$2::uuid,delivery=$3::jsonb,delivery_hash=$4,updated_at=clock_timestamp()
                    where run_id=$1::uuid""",context['run_id'],snapshot_id,json.dumps(delivery),canonical_hash(delivery))
            return StageResult(disposition='ADVANCE',reason='FROZEN_DATA_READY',references={
                'requirement_id':requirement['requirement_id'],'snapshot_id':snapshot_id,'delivery_hash':canonical_hash(delivery)})
        except DataUseDeniedError:
            return await self._wait(context,'DATA_PERMISSION_DENIED')
        except DataHubError:
            return await self._wait(context,'DATA_SOURCE_OR_PROJECTION_PENDING')
        except (ValueError,LookupError):
            return await self._wait(context,'DATA_VALIDATION_OR_PROJECTION_REQUIRED')

    async def _wait(self, context, reason):
        await (await self.repository.pool()).execute("update workflow.data_requirements set state='WAITING',reason=$2,updated_at=clock_timestamp() where run_id=$1::uuid",context['run_id'],reason)
        return StageResult(disposition='WAIT',reason=reason)

    async def _check(self, context, snapshot, rows):
        plan=context['request'];source=plan.data_requirement
        async with (await self.repository.pool()).acquire() as connection:
            return await assess_frozen_input(connection,snapshot,rows,instrument_id=plan.instrument_id,
                technical_paper=plan.mode=='synthetic_paper',minimum=source.min_bars if source else 200,
                maximum=source.max_bars if source else 10000,provider_id=source.provider_id if source else None,
                start_at=source.start_at if source else None,end_at=source.end_at if source else None)
