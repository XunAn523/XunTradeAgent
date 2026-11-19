import json

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.research_results import ResearchResults
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.combinations import build_combinations
from platforms.workflow_hub.domain.contracts import StageResult
from platforms.workflow_hub.application.refinement_plans import get_plan,role_result
from platforms.workflow_hub.domain.refinements import reweight_combination


class CombinationService:
    def __init__(self,repository,snapshots):
        self.repository,self.study,self.results=repository,StudyDesignService(repository,snapshots),ResearchResults(repository)

    async def get(self,run_id,generation):
        row=await (await self.repository.pool()).fetchrow('select * from workflow.combination_sets where run_id=$1::uuid and generation=$2',run_id,generation)
        if row is None:return None
        body=decoded(row['body'])
        if canonical_hash(body)!=row['body_hash']:raise WorkflowConflict('Combination set integrity check failed')
        return {**dict(row),'set_id':str(row['set_id']),'role_result_id':str(row['role_result_id']),'body':body}

    async def execute(self,context):
        design,_=await self.study.research_input(context['run_id'])
        saved=await self.get(context['run_id'],context['generation'])
        if saved is None:
            refinement=await get_plan(self.repository,context['run_id'],context['generation']) if context['generation'] else None
            roles=await role_result(self.repository,self.results,context['run_id'],context['generation'])
            if roles is None:return StageResult(disposition='WAIT',reason='ROLE_RESULT_REQUIRED')
            from platforms.workflow_hub.application.runtime_successors import successor_for
            successor=await successor_for(self.repository,context['run_id']) if context['generation']==0 else None
            if refinement and refinement['action']=='COMBINATION':
                if roles['result_hash']!=refinement['body']['source_role_result_hash']:raise WorkflowConflict('Combination refinement role source changed')
                choices=[reweight_combination(refinement['body']['parent_combination'],refinement['body']['target_role'])]
            elif successor and successor['body']['action']=='COMBINATION':
                from copy import deepcopy
                parent=deepcopy(successor['body']['parent_combination']);lookup={item['candidate_hash']:item for item in roles['metadata']['candidates']}
                for entries in parent['descriptor']['roles'].values():
                    for entry in entries:
                        if entry['candidate_hash'] not in lookup:return StageResult(disposition='NO_QUALIFIED_CANDIDATE',reason='RUNTIME_RETAINED_COMPONENT_INVALID')
                        entry['mapping']=lookup[entry['candidate_hash']]['mapping']
                parent['descriptor'].update(plan_hash=design['plan_hash'],snapshot_hash=design['snapshot_hash'])
                parent['combination_hash']=canonical_hash(parent['descriptor'])
                choices=[reweight_combination(parent,successor['body']['target_role'])]
            else:choices=build_combinations(roles['body'],design['plan'],max_count=1 if successor else refinement['body']['maximum_new_combinations'] if refinement else 8)
            body={'version':'workflow-combination-set-v1','role_result_hash':roles['result_hash'],
                'plan_hash':design['plan_hash'],'snapshot_hash':design['snapshot_hash'],
                'combinations':choices,
                'formal_components_qualified':False,'scope':'SYNTHETIC_TECHNICAL'}
            async with (await self.repository.pool()).acquire() as connection,connection.transaction():
                await self.repository.fence(connection,context['_lease']['dispatch_id'],context['_lease']['token'])
                run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
                if (run['generation']!=context['generation'] or str(run['current_step_id'])!=context['step_id']
                        or run['state'] not in {'RUNNING','PAUSED'}):raise WorkflowConflict('Combination stage no longer current')
                await connection.execute('''insert into workflow.combination_sets(set_id,run_id,generation,role_result_id,body,body_hash)
                    values($1::uuid,$2::uuid,$3,$4::uuid,$5::jsonb,$6)''',new_uuid7(),context['run_id'],context['generation'],roles['result_id'],json.dumps(body),canonical_hash(body))
            saved=await self.get(context['run_id'],context['generation'])
        return StageResult(disposition='ADVANCE' if saved['body']['combinations'] else 'NO_QUALIFIED_CANDIDATE',
            reason='COMBINATIONS_FROZEN' if saved['body']['combinations'] else 'NO_VALID_COMBINATION',
            references={'combination_set_id':saved['set_id'],'combination_set_hash':saved['body_hash']})

    async def close(self):await self.results.close()
