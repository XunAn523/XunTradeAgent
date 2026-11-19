"""PG complex manifests plus immutable archives and verified CH series."""
import json
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.analytics import AnalyticsStore,AnalyticsUnavailable
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.repository import WorkflowConflict


class ResearchResults:
    def __init__(self,repository):self.repository,self._analytics=repository,None

    @property
    def analytics(self):
        if self._analytics is None:self._analytics=AnalyticsStore(self.repository.database_url)
        return self._analytics

    async def get(self,run_id,generation,kind,*,include_series=False):
        pool=await self.repository.pool()
        row=await pool.fetchrow('select * from workflow.research_results where run_id=$1::uuid and generation=$2 and kind=$3',run_id,generation,kind)
        if row is None:return None
        metadata=decoded(row['metadata'])
        if canonical_hash(metadata)!=row['metadata_hash']:raise WorkflowConflict('Research manifest integrity check failed')
        projection=await pool.fetchrow('select state,series_counts from core.analytics_projections where projection_id=$1',row['projection_id'])
        result={**dict(row),'result_id':str(row['result_id']),'projection_id':str(row['projection_id']),
            'metadata':metadata,'projection_state':projection['state']}
        if include_series:
            if projection['state']!='READY':raise AnalyticsUnavailable('Research series projection is pending')
            series={}
            counts=decoded(projection['series_counts'])
            if not isinstance(counts,dict) or sum(counts.values())>1000000:raise WorkflowConflict('Research projection budget invalid')
            for name,count in counts.items():
                values=[]
                for offset in range(0,count,1000):values.extend(await self.analytics.read_points(result['projection_id'],name,offset,min(1000,count-offset)))
                if len(values)!=count:raise WorkflowConflict('Research series has missing points')
                series[name]=values
            result['body']={**metadata,'series':series}
            if canonical_hash(result['body'])!=row['result_hash']:raise WorkflowConflict('Research projection differs from frozen result')
        return result

    async def save(self,context,kind,body):
        existing=await self.get(context['run_id'],context['generation'],kind)
        full_hash=canonical_hash(body)
        if existing:
            if existing['result_hash']!=full_hash:raise WorkflowConflict('Research identity has different results')
            return existing
        identifier=new_uuid7();metadata={key:value for key,value in body.items() if key!='series'}
        projection=await self.analytics.observe('workflow-research',identifier,body)
        async with (await self.repository.pool()).acquire() as connection,connection.transaction():
            await self.repository.fence(connection,context['_lease']['dispatch_id'],context['_lease']['token'])
            run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
            if (run['generation']!=context['generation'] or str(run['current_step_id'])!=context['step_id']
                    or run['state'] not in {'RUNNING','PAUSED'}):
                raise WorkflowConflict('Research generation no longer current')
            await connection.execute('''insert into workflow.research_results(result_id,run_id,generation,kind,metadata,metadata_hash,result_hash,projection_id)
                values($1::uuid,$2::uuid,$3,$4,$5::jsonb,$6,$7,$8::uuid)''',identifier,context['run_id'],context['generation'],kind,
                json.dumps(metadata),canonical_hash(metadata),full_hash,projection)
            await self.repository.enqueue_in(connection,'workflow-wake',context['run_id'],identifier,{
                'run_id':context['run_id'],'generation':context['generation'],'stage':str(context['stage']),'projection_id':projection})
        return await self.get(context['run_id'],context['generation'],kind)

    async def close(self):
        if self._analytics is not None:await self._analytics.close()
