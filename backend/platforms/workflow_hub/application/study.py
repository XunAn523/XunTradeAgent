import json

from platforms.data_hub.domain.data_use import DataUse
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.domain.contracts import StageResult
from platforms.workflow_hub.domain.study import study_plan,future_study_plan


class StudyDesignService:
    def __init__(self, repository, snapshots):
        self.repository,self.snapshots=repository,snapshots

    async def get(self, run_id):
        row=await (await self.repository.pool()).fetchrow('select * from workflow.study_designs where run_id=$1::uuid',run_id)
        if row is None:return None
        plan=decoded(row['plan'])
        if canonical_hash(plan)!=row['plan_hash']:
            raise WorkflowConflict('Study design integrity check failed')
        return {**dict(row),'design_id':str(row['design_id']),'run_id':str(row['run_id']),
                'requirement_id':str(row['requirement_id']),'snapshot_id':str(row['snapshot_id']),'plan':plan}

    async def execute(self, context):
        delivery=await DataDeliveryService(self.repository,None).get(context['run_id'])
        if delivery is None or delivery['state']!='READY':
            return StageResult(disposition='WAIT',reason='DATA_DELIVERY_REQUIRED')
        snapshot,rows=await self.snapshots.read_rows(delivery['snapshot_id'],DataUse.FACTOR)
        if snapshot['snapshot_hash']!=delivery['delivery']['snapshot_hash']:
            raise WorkflowConflict('Study snapshot differs from data delivery')
        from platforms.workflow_hub.application.runtime_successors import successor_for
        successor=await successor_for(self.repository,context['run_id'])
        if successor and (successor['body']['known_snapshot_id']!=snapshot['snapshot_id']
                or successor['body']['known_snapshot_hash']!=snapshot['snapshot_hash']):
            raise WorkflowConflict('Runtime successor known input differs')
        from platforms.workflow_hub.domain.qualification_policy import V1, frozen_policy
        previous=await self.get(context['run_id'])
        legacy=previous is not None and frozen_policy(previous['plan'])[0]==V1
        try:plan=(future_study_plan(len(rows),declared_at=successor['created_at'].isoformat(),
            known_last_close=rows[-1]['close_time'],legacy=legacy)
            if successor else study_plan(len(rows),legacy=legacy))
        except ValueError:
            return StageResult(disposition='WAIT',reason='STUDY_EFFECTIVE_SAMPLES_INSUFFICIENT')
        if successor:plan['future_holdout']['clock_evidence']=successor['body'].get('clock_evidence','WALL_CLOCK_ONLY')
        scope='SYNTHETIC_TECHNICAL' if delivery['delivery']['data_origin']=='OWNED_SYNTHETIC' else 'UNSEEN_HOLDOUT_REQUIRED'
        async with (await self.repository.pool()).acquire() as connection:
            async with connection.transaction():
                await connection.fetchrow('select run_id from workflow.runs where run_id=$1::uuid for update',context['run_id'])
                await connection.execute('''insert into workflow.study_designs(design_id,run_id,requirement_id,snapshot_id,snapshot_hash,scope,plan,plan_hash)
                    values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5,$6,$7::jsonb,$8) on conflict(run_id) do nothing''',
                    new_uuid7(),context['run_id'],delivery['requirement_id'],snapshot['snapshot_id'],snapshot['snapshot_hash'],scope,json.dumps(plan),canonical_hash(plan))
        design=await self.get(context['run_id'])
        if design['snapshot_hash']!=snapshot['snapshot_hash'] or design['plan_hash']!=canonical_hash(plan):
            raise WorkflowConflict('An existing study cannot be silently redesigned')
        if design['scope']!='SYNTHETIC_TECHNICAL':
            return StageResult(disposition='WAIT',reason='WAITING_FOR_UNSEEN_HOLDOUT_DESIGN')
        return StageResult(disposition='ADVANCE',reason='TECHNICAL_STUDY_FROZEN',references={
            'design_id':design['design_id'],'plan_hash':design['plan_hash'],'snapshot_id':design['snapshot_id']})

    async def research_input(self, run_id, *, use=DataUse.FACTOR):
        design=await self.get(run_id)
        if design is None or design['scope']!='SYNTHETIC_TECHNICAL' or design['holdout_bundle_hash'] is not None:
            raise WorkflowConflict('Study does not grant further candidate-search input')
        snapshot,rows=await self.snapshots.read_rows(design['snapshot_id'],use)
        if snapshot['snapshot_hash']!=design['snapshot_hash']:
            raise WorkflowConflict('Fixed study input changed')
        # The research computation gets train/selection prefix, never final holdout rows.
        prefix=rows[:design['plan']['research_prefix_stop']]
        if len(prefix)>=design['plan']['segments']['holdout']['start']:
            raise WorkflowConflict('Research prefix overlaps sealed holdout')
        return design,prefix

    async def model_input(self, run_id):
        design,prefix=await self.research_input(run_id)
        stop=design['plan']['segments']['train']['stop']
        return design,prefix[:stop]
