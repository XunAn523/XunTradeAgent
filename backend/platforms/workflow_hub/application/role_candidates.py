from pathlib import Path
import os

from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.research_results import ResearchResults
from platforms.workflow_hub.adapters.role_process import compute_roles
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.contracts import StageResult
from platforms.workflow_hub.domain.role_factors import ROLES


class RoleCandidateService:
    def __init__(self,repository,snapshots):
        self.repository,self.study,self.results=repository,StudyDesignService(repository,snapshots),ResearchResults(repository)

    async def execute(self,context,call):
        design,rows=await self.study.research_input(context['run_id'])
        saved=await self.results.get(context['run_id'],context['generation'],'ROLE_EVALUATION')
        if saved is None:
            proposals=call['response'];refinement=None;source=None
            from platforms.workflow_hub.application.runtime_successors import successor_for
            successor=await successor_for(self.repository,context['run_id']) if context['generation']==0 else None
            if successor and successor['body']['action']=='FACTOR_SEARCH':
                target=successor['body']['target_role']
                retained=[item for item in successor['body']['source_proposals'] if item['role']!=target]
                changes=[item for item in proposals['proposals'] if item['role']==target][:16-len(retained)]
                proposals={'proposals':retained+changes}
            if context['generation']:
                from platforms.workflow_hub.application.refinement_plans import get_plan
                refinement=await get_plan(self.repository,context['run_id'],context['generation'])
                if refinement is None or refinement['action']!='FACTOR_SEARCH':raise ValueError('FACTOR_REFINEMENT_PLAN_REQUIRED')
                source=await self.results.get(context['run_id'],refinement['body']['role_source_generation'],'ROLE_EVALUATION',include_series=True)
                if source['result_hash']!=refinement['body']['source_role_result_hash']:raise ValueError('FACTOR_REFINEMENT_SOURCE_CHANGED')
                target=refinement['body']['target_role']
                retained=[{key:candidate[key] for key in ('role','name','hypothesis','formula')} for candidate in source['metadata']['candidates'] if candidate['role']!=target]
                changes=[proposal for proposal in proposals['proposals'] if proposal['role']==target][:16-len(retained)]
                proposals={'proposals':retained+changes}
            root=Path(os.getenv('WORKFLOW_COMPUTE_DIR',str(Path(__file__).resolve().parents[3]/'var/workflow-compute')))
            try:body=await compute_roles(context['run_id'],{'proposals':proposals,'rows':rows,'plan':design['plan']},root/new_uuid7())
            except ValueError as error:
                if str(error).startswith('ROLE_COMPUTE_'):return StageResult(disposition='WAIT',reason='ROLE_COMPUTE_REVIEW_REQUIRED')
                raise
            body.update(model_call_id=call['call_id'],model_response_hash=call['response_hash'],proposal_origin=call['origin'],
                snapshot_hash=design['snapshot_hash'],plan_hash=design['plan_hash'])
            if successor:
                body.update(runtime_successor_hash=successor['body_hash'],parent_role_result_hash=successor['body']['parent_role_result_hash'],
                    mapping_policy=successor['body']['mapping_policy'],parent_model_call_id=successor['body']['parent_model_call_id'])
                if successor['body']['action']=='FACTOR_SEARCH':
                    from platforms.workflow_hub.domain.role_factors import compile_factor
                    from platforms.factor_hub.domain.mining_contracts import canonical_hash
                    target=successor['body']['target_role']
                    prior={canonical_hash({'role':item['role'],'ir':compile_factor(item['formula'])})
                        for item in successor['body']['source_proposals'] if item['role']==target}
                    body['runtime_no_new_hypothesis']=not any(item['role']==target and item['candidate_hash'] not in prior for item in body['candidates'])
            if refinement:
                body.update(refinement_plan_hash=refinement['body_hash'],parent_role_result_hash=source['result_hash'],changed_role=refinement['body']['target_role'])
                old={candidate['candidate_hash']:candidate for candidate in source['metadata']['candidates']}
                new_targets={candidate['candidate_hash'] for candidate in body['candidates'] if candidate['role']==refinement['body']['target_role']}
                body['refinement_no_new_hypothesis']=not (new_targets-set(old))
                for candidate in body['candidates']:
                    if candidate['role']!=refinement['body']['target_role']:
                        original=old.get(candidate['candidate_hash'])
                        if original is None or any(candidate[key]!=original[key] for key in ('ir','mapping','role_reports')):
                            raise ValueError('REFINEMENT_CHANGED_A_FIXED_ROLE')
                        candidate['proposal_call_id']=original.get('proposal_call_id',source['metadata']['model_call_id'])
                    else:candidate['proposal_call_id']=call['call_id']
            saved=await self.results.save(context,'ROLE_EVALUATION',body)
        if saved['projection_state']!='READY':return StageResult(disposition='WAIT',reason='ROLE_PROJECTION_PENDING')
        verified=await self.results.get(context['run_id'],context['generation'],'ROLE_EVALUATION',include_series=True)
        unchanged=verified['metadata'].get('refinement_no_new_hypothesis',False) or verified['metadata'].get('runtime_no_new_hypothesis',False)
        qualified=set(verified['metadata']['covered_roles'])==set(ROLES) and not unchanged
        return StageResult(disposition='ADVANCE' if qualified else 'NO_QUALIFIED_CANDIDATE',
            reason='FOUR_ROLE_CANDIDATES_VERIFIED' if qualified else 'REFINEMENT_NO_NEW_HYPOTHESIS' if unchanged else 'FOUR_ROLE_COVERAGE_MISSING',
            references={'role_result_id':saved['result_id'],'role_result_hash':saved['result_hash']})

    async def close(self):await self.results.close()
