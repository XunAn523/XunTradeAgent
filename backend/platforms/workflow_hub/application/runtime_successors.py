"""Append a new research activity without changing the running strategy/account."""
import json

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.adapters.research_results import ResearchResults
from platforms.workflow_hub.application.campaign_budget import CampaignBudget,budget_for
from platforms.workflow_hub.application.refinement_plans import role_result
from platforms.workflow_hub.domain.contracts import WorkflowRequest
from platforms.workflow_hub.domain.model_proposals import request_reservation


async def successor_for(repository,run_id,*,parent=False):
    field='parent_run_id' if parent else 'child_run_id'
    row=await (await repository.pool()).fetchrow('select * from workflow.runtime_successors where '+field+'=$1::uuid',run_id)
    if row is None:return None
    body=decoded(row['body'])
    if canonical_hash(body)!=row['body_hash']:raise WorkflowConflict('Runtime successor identity changed')
    return {**dict(row),'parent_run_id':str(row['parent_run_id']),'child_run_id':str(row['child_run_id']),'body':body}


class RuntimeSuccessors:
    def __init__(self,repository):self.repository,self.results=repository,ResearchResults(repository)

    async def spawn(self,context,plan,contrast):
        repo=self.repository;body=plan['body'];action=contrast['metadata']['decision']
        if (body.get('actual_session_count',0)<3 or body.get('scope')!='RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT'
                or body.get('known_data_status')!='EXPOSED_NOW_NOT_UNSEEN' or action['action'] not in {'FACTOR_SEARCH','COMBINATION'}
                or action.get('scope')!='RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT' or action.get('real_alpha_qualified') is not False
                or contrast['metadata'].get('feedback_plan_hash')!=plan['body_hash']):
            raise WorkflowConflict('Actual scoped runtime feedback is required')
        checked=await self.results.get(context['run_id'],context['generation'],'RUNTIME_CONTRAST',include_series=True)
        if checked is None or checked['result_id']!=contrast['result_id'] or checked['result_hash']!=contrast['result_hash']:
            raise WorkflowConflict('Runtime successor contrast differs')
        root=await self.results.get(context['run_id'],context['generation'],'PAPER_RUNTIME',include_series=True)
        if root is None or root['result_hash']!=body['runtime_result_hash'] or root['result_id']!=str(plan['runtime_result_id']):
            raise WorkflowConflict('Runtime successor evidence differs')
        roles=await role_result(repo,self.results,context['run_id'],context['generation'])
        pool=await repo.pool()
        parent_bundle=await pool.fetchrow('select body,bundle_hash from workflow.strategy_bundles where bundle_hash=$1 and run_id=$2::uuid',body['parent_bundle_hash'],context['run_id'])
        if parent_bundle is None:raise WorkflowConflict('Runtime parent bundle is missing')
        bundle=decoded(parent_bundle['body'])
        if canonical_hash(bundle)!=parent_bundle['bundle_hash']:raise WorkflowConflict('Runtime parent bundle changed')
        if bundle['role_result_hash']!=roles['result_hash']:raise WorkflowConflict('Runtime parent role result differs')
        selected={item['candidate_hash'] for item in bundle['candidates']}
        retained=[{key:item[key] for key in ('role','name','hypothesis','formula')} for item in roles['metadata']['candidates'] if item['candidate_hash'] in selected]
        successor={'version':'workflow-runtime-successor-v1','action':action['action'],'target_role':action['target_role'],
            'parent_bundle_hash':body['parent_bundle_hash'],'parent_role_result_hash':roles['result_hash'],
            'parent_model_call_id':roles['metadata'].get('model_call_id'),'source_proposals':retained,
            'parent_combination':bundle['combination'],'feedback':action,
            'known_snapshot_id':body['known_snapshot_id'],'known_snapshot_hash':body['known_snapshot_hash'],
            'mapping_policy':'REFIT_ON_NEW_CHILD_TRAIN_ONLY_PARENT_RUNNING_MAPPINGS_UNCHANGED',
            'maximum_new_combinations':1,'independent_policy':'NEW_FUTURE_SESSIONS_AFTER_CHILD_DESIGN',
            'real_alpha_qualified':False,'live_qualified':False}
        async with pool.acquire() as c,c.transaction():
            await repo.fence(c,context['_lease']['dispatch_id'],context['_lease']['token'])
            from platforms.workflow_hub.application.paper_router import BundlePaperRouter
            binding=await BundlePaperRouter(repo,None,None,None).authority(c,str(plan['binding_id']))
            fixed=await c.fetchrow('select * from workflow.runtime_feedback_plans where run_id=$1::uuid',context['run_id'])
            if (fixed is None or fixed['body_hash']!=plan['body_hash'] or fixed['binding_id']!=binding['binding_id']
                    or body['parent_bundle_hash']!=binding['bundle_hash']):raise WorkflowConflict('Runtime successor fixed plan differs')
            run=await c.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
            if (run['stage']!='RECONCILIATION' or run['generation']!=context['generation']
                    or str(run['current_step_id'])!=context['step_id'] or run['state'] not in {'RUNNING','PAUSED'}):
                raise WorkflowConflict('Runtime successor parent is no longer current')
            previous=await c.fetchrow('select * from workflow.runtime_successors where parent_run_id=$1::uuid',context['run_id'])
            if previous:
                if previous['body_hash']!=canonical_hash(successor) or str(previous['contrast_result_id'])!=contrast['result_id']:
                    raise WorkflowConflict('Runtime successor cannot be replaced')
                return str(previous['child_run_id']),None
            budget=await budget_for(c,context['run_id'],lock=True)
            if budget is None:return None,'RUNTIME_SUCCESSOR_MODEL_AUTHORITY_REQUIRED'
            count=await c.fetchval('select count(*) from workflow.campaign_members where grant_id=$1',budget['grant_id'])
            if count>=budget['max_runs']:return None,'RUNTIME_SUCCESSOR_ACTIVITY_LIMIT'
            if action['action']=='FACTOR_SEARCH':
                calls=await c.fetchval('select count(*) from workflow.model_calls where grant_id=$1',budget['grant_id'])
                if (calls>=budget['max_model_requests'] or budget['committed_cny']+budget['reserved_cny']+request_reservation()>budget['authorized_cny']):
                    return None,'RUNTIME_SUCCESSOR_MODEL_BUDGET_EXHAUSTED'
            child=await repo.create_in(c,WorkflowRequest(instrument_id=context['request'].instrument_id,mode='synthetic_paper',
                snapshot_id=body['known_snapshot_id'],budget=context['request'].budget),'runtime-successor:'+context['run_id'])
            await CampaignBudget.link_in(c,budget['grant_id'],context['run_id'],child['run_id'],'RUNTIME_FEEDBACK',root['result_hash'],root['result_id'])
            await c.execute('''insert into workflow.runtime_successors(parent_run_id,child_run_id,contrast_result_id,body,body_hash)
                values($1::uuid,$2::uuid,$3::uuid,$4::jsonb,$5)''',context['run_id'],child['run_id'],contrast['result_id'],json.dumps(successor),canonical_hash(successor))
            if run['state']=='PAUSED':await c.execute("update workflow.runs set state='PAUSED',reason='PARENT_PAUSED_DURING_SUCCESSOR_CREATION' where run_id=$1::uuid",child['run_id'])
            return child['run_id'],None

    async def close(self):await self.results.close()
