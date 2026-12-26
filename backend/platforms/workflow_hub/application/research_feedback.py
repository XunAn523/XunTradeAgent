import json
import os
from pathlib import Path

from platforms.data_hub.domain.data_use import DataUse
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.bundle_process import compute_backtests
from platforms.workflow_hub.adapters.research_results import ResearchResults
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.application.bundle_research import BundleResearchService,admit_backtests
from platforms.workflow_hub.application.refinement_plans import get_plan,role_result
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.contracts import StageResult
from platforms.workflow_hub.domain.model_proposals import proposal_ceiling
from platforms.workflow_hub.domain.refinements import route,POLICY
from platforms.workflow_hub.application.campaign_budget import budget_for,model_request_count


class ResearchFeedbackService:
    def __init__(self,repository,snapshots):
        self.repository,self.study,self.results=repository,StudyDesignService(repository,snapshots),ResearchResults(repository)
        self.research=BundleResearchService(repository,snapshots)

    async def _select(self,context,bundle,backtest,attribution,decision):
        from platforms.workflow_hub.domain.bundles import verify_selection
        design=await self.study.get(context['run_id'])
        verify_selection(bundle,design['plan'],backtest['body'])
        rationale={'policy':POLICY,'decision':decision,'research_result_hash':backtest['result_hash'],
            'attribution_result_hash':attribution['result_hash'],'feedback_scope':'TRAIN_AND_SELECTION_ONLY',
            'qualification':'SYNTHETIC_TECHNICAL_ONLY','real_alpha_qualified':False}
        async with (await self.repository.pool()).acquire() as connection,connection.transaction():
            await self.repository.fence(connection,context['_lease']['dispatch_id'],context['_lease']['token'])
            run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
            if (run['generation']!=context['generation'] or str(run['current_step_id'])!=context['step_id']
                    or run['state'] not in {'RUNNING','PAUSED'}):raise WorkflowConflict('Final selection stage no longer current')
            previous=await connection.fetchrow('select * from workflow.strategy_selections where run_id=$1::uuid',context['run_id'])
            if previous:
                if str(previous['bundle_id'])!=bundle['bundle_id'] or previous['rationale_hash']!=canonical_hash(rationale):
                    raise WorkflowConflict('The final strategy selection is already frozen')
            else:
                await connection.execute('''insert into workflow.strategy_selections(run_id,bundle_id,research_result_id,rationale,rationale_hash)
                    values($1::uuid,$2::uuid,$3::uuid,$4::jsonb,$5)''',context['run_id'],bundle['bundle_id'],backtest['result_id'],json.dumps(rationale),canonical_hash(rationale))
        return StageResult(disposition='ADVANCE',reason='SEARCH_STOPPED_BUNDLE_SELECTION_FROZEN',references={
            'bundle_id':bundle['bundle_id'],'bundle_hash':bundle['bundle_hash'],'attribution_result_hash':attribution['result_hash']})

    async def _refine(self,context,bundle,roles,backtest,attribution,decision):
        pool=await self.repository.pool()
        consumed=await pool.fetchval('select coalesce(sum(trial_count),0) from workflow.backtest_admissions where run_id=$1::uuid',context['run_id'])
        # One refinement tests one combination plus the independent replay.
        # V2 also spends a stress replay and keeps room for both Paper contrasts.
        from platforms.workflow_hub.domain.qualification_policy import V2
        needed=3
        if bundle['body']['version']==V2:
            needed+=1+(2 if context['request'].mode=='synthetic_paper' else 0)
        if (context['generation']>=1 or context['generation']+1>=context['request'].budget.max_generations or consumed+needed>24):
            return None
        if decision['action']=='FACTOR_SEARCH':
            async with pool.acquire() as connection:budget=await budget_for(connection,context['run_id'])
            calls=await model_request_count(pool,budget['grant_id']) if budget else 0
            if (budget is None or calls>=budget['max_model_requests']
                    or budget['committed_cny']+budget['reserved_cny']+proposal_ceiling()>budget['authorized_cny']):
                return StageResult(disposition='WAIT',reason='REFINEMENT_MODEL_BUDGET_REQUIRED')
        body={'version':'workflow-refinement-plan-v1','action':decision['action'],'target_role':decision['target_role'],
            'parent_generation':context['generation'],'generation':context['generation']+1,'role_source_generation':roles['generation'],
            'source_role_result_hash':roles['result_hash'],'source_role_result_id':roles['result_id'],
            'source_backtest_result_hash':backtest['result_hash'],'source_attribution_result_hash':attribution['result_hash'],
            'parent_bundle_hash':bundle['bundle_hash'],'parent_combination':bundle['body']['combination'],
            'maximum_new_combinations':1,'maximum_refinement_rounds':1,'fixed_snapshot_hash':bundle['body']['snapshot_hash'],
            'fixed_execution_hash':canonical_hash(bundle['body']['execution']),
            'feedback':{'scope':'TRAIN_AND_SELECTION_ONLY','target_role':decision['target_role'],
                'reason':decision['reason'],'effects':decision['effects'],'threshold':decision['threshold'],
                'interpretation':'CONTROLLED_SYNTHETIC_SIMULATION_NOT_REAL_ALPHA'}}
        async with pool.acquire() as connection,connection.transaction():
            await self.repository.fence(connection,context['_lease']['dispatch_id'],context['_lease']['token'])
            run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
            if (run['generation']!=context['generation'] or str(run['current_step_id'])!=context['step_id']
                    or run['state'] not in {'RUNNING','PAUSED'}):raise WorkflowConflict('Refinement parent is no longer current')
            previous=await connection.fetchrow('select * from workflow.refinement_plans where run_id=$1::uuid and generation=$2',context['run_id'],body['generation'])
            if previous:
                if previous['body_hash']!=canonical_hash(body):raise WorkflowConflict('Refinement identity has changed')
                identifier=str(previous['plan_id'])
            else:
                identifier=new_uuid7()
                await connection.execute('''insert into workflow.refinement_plans(plan_id,run_id,generation,parent_generation,action,body,body_hash)
                    values($1::uuid,$2::uuid,$3,$4,$5,$6::jsonb,$7)''',identifier,context['run_id'],body['generation'],context['generation'],body['action'],json.dumps(body),canonical_hash(body))
        return StageResult(disposition='REFINE_FACTORS' if body['action']=='FACTOR_SEARCH' else 'REFINE_COMBINATION',
            reason='SCOPED_REFINEMENT_PLAN_FROZEN',references={'refinement_plan_id':identifier,'refinement_plan_hash':canonical_hash(body)})

    async def execute(self,context):
        design,rows=await self.study.research_input(context['run_id'],use=DataUse.BACKTEST)
        backtest=await self.results.get(context['run_id'],context['generation'],'BUNDLE_BACKTEST',include_series=True)
        if backtest is None:return StageResult(disposition='WAIT',reason='BUNDLE_RESEARCH_RESULT_REQUIRED')
        trials=backtest['metadata']['trials']
        if not trials:return StageResult(disposition='NO_QUALIFIED_CANDIDATE',reason='NO_RESEARCH_BUNDLE')
        selected=backtest['metadata']['selected_bundle_hash']
        trial=next((item for item in trials if item['bundle_hash']==selected),None) or sorted(trials,key=lambda item:(-item['selection']['header']['metrics']['net_profit'],item['bundle_hash']))[0]
        bundle=next(item for item in await self.research.bundles(context['run_id'],context['generation']) if item['bundle_hash']==trial['bundle_hash'])
        roles=await role_result(self.repository,self.results,context['run_id'],context['generation'])
        saved=await self.results.get(context['run_id'],context['generation'],'BUNDLE_ATTRIBUTION')
        passed=all(trial[phase]['qualification']['passed'] for phase in ('train','selection'))
        if saved is None:
            if context['generation']:
                plan=await get_plan(self.repository,context['run_id'],context['generation'])
                if plan is None:raise WorkflowConflict('Child research has no fixed refinement plan')
                body={'version':'workflow-planned-recheck-v1','series':{},'parent_plan_hash':plan['body_hash'],
                    'decision':{'action':'FREEZE' if passed else 'NO_QUALIFIED_CANDIDATE',
                        'reason':'FINITE_PLANNED_RECHECK_COMPLETE','policy':POLICY},
                    'evidence':'NEW_SCOPED_BACKTEST_AFTER_ONE_PREDECLARED_CHANGE_NO_NEW_ABLATION_CLAIM'}
            else:
                payload={'operation':'ABLATION','bundle':{'bundle_hash':bundle['bundle_hash'],'body':bundle['body']},
                    'rows':rows,'plan':design['plan'],'reference_report_hash':trial['selection']['report_hash']}
                if not await admit_backtests(self.repository,context,'ABLATION',4,canonical_hash(payload),design['plan']):
                    return StageResult(disposition='OBSERVE' if passed else 'NO_QUALIFIED_CANDIDATE',reason='ATTRIBUTION_BACKTEST_BUDGET_EXHAUSTED')
                directory=Path(os.getenv('WORKFLOW_COMPUTE_DIR',str(Path(__file__).resolve().parents[3]/'var/workflow-compute')))/new_uuid7()
                body=await compute_backtests(context['run_id'],payload,directory)
                body['decision']=route(trial,bundle,roles['body'],body)
            body.update(backtest_result_hash=backtest['result_hash'],role_result_hash=roles['result_hash'],
                selected_bundle_hash=bundle['bundle_hash'],feedback_scope='TRAIN_AND_SELECTION_ONLY',real_alpha_qualified=False)
            saved=await self.results.save(context,'BUNDLE_ATTRIBUTION',body)
        if saved['projection_state']!='READY':return StageResult(disposition='WAIT',reason='BUNDLE_ATTRIBUTION_PROJECTION_PENDING')
        verified=await self.results.get(context['run_id'],context['generation'],'BUNDLE_ATTRIBUTION',include_series=True)
        decision=verified['metadata']['decision']
        if decision['action'] in {'FACTOR_SEARCH','COMBINATION'}:
            result=await self._refine(context,bundle,roles,backtest,verified,decision)
            if result is not None:return result
            if passed:return await self._select(context,bundle,backtest,verified,{**decision,'action':'FREEZE_AT_FINITE_SEARCH_LIMIT'})
            return StageResult(disposition='NO_QUALIFIED_CANDIDATE',reason='REFINEMENT_BUDGET_EXHAUSTED')
        if decision['action']=='FREEZE':return await self._select(context,bundle,backtest,verified,decision)
        return StageResult(disposition='OBSERVE' if decision['action']=='OBSERVE' else 'NO_QUALIFIED_CANDIDATE',reason=decision['reason'])

    async def close(self):await self.results.close();await self.research.close()
