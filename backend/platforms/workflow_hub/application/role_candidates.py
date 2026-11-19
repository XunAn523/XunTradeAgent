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
            root=Path(os.getenv('WORKFLOW_COMPUTE_DIR',str(Path(__file__).resolve().parents[3]/'var/workflow-compute')))
            try:body=await compute_roles(context['run_id'],{'proposals':call['response'],'rows':rows,'plan':design['plan']},root/new_uuid7())
            except ValueError as error:
                if str(error).startswith('ROLE_COMPUTE_'):return StageResult(disposition='WAIT',reason='ROLE_COMPUTE_REVIEW_REQUIRED')
                raise
            body.update(model_call_id=call['call_id'],model_response_hash=call['response_hash'],proposal_origin=call['origin'],
                snapshot_hash=design['snapshot_hash'],plan_hash=design['plan_hash'])
            saved=await self.results.save(context,'ROLE_EVALUATION',body)
        if saved['projection_state']!='READY':return StageResult(disposition='WAIT',reason='ROLE_PROJECTION_PENDING')
        verified=await self.results.get(context['run_id'],context['generation'],'ROLE_EVALUATION',include_series=True)
        qualified=set(verified['metadata']['covered_roles'])==set(ROLES)
        return StageResult(disposition='ADVANCE' if qualified else 'NO_QUALIFIED_CANDIDATE',
            reason='FOUR_ROLE_CANDIDATES_VERIFIED' if qualified else 'FOUR_ROLE_COVERAGE_MISSING',
            references={'role_result_id':saved['result_id'],'role_result_hash':saved['result_hash']})

    async def close(self):await self.results.close()
