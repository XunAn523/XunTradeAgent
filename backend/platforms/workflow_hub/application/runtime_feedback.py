"""Reconciled runtime evidence is separate from independent validation results."""
import json
import os
from pathlib import Path

from platforms.data_hub.domain.data_use import DataUse,DataUseDeniedError
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.bundle_process import compute_backtests
from platforms.workflow_hub.adapters.research_results import ResearchResults
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.application.bundle_research import admit_backtests
from platforms.workflow_hub.application.paper_runtime import BundlePaperRuntime
from platforms.workflow_hub.application.refinement_plans import role_result
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.contracts import StageResult
from platforms.workflow_hub.domain.paper_admission import PaperAdmissionDenied
from platforms.workflow_hub.domain.runtime_feedback import MINIMUM_SESSIONS,contrast_role,window_reason,decision


class RuntimeFeedbackService:
    def __init__(self,repository,snapshots,reader=None):
        self.repository,self.snapshots=repository,snapshots
        self.runtime=BundlePaperRuntime(repository,snapshots,reader)
        self.results=ResearchResults(repository)

    async def plan(self,run_id):
        row=await (await self.repository.pool()).fetchrow('select * from workflow.runtime_feedback_plans where run_id=$1::uuid',run_id)
        if row is None:return None
        body=decoded(row['body'])
        if canonical_hash(body)!=row['body_hash']:raise WorkflowConflict('Runtime feedback plan changed')
        return {**dict(row),'body':body}

    async def evidence(self,context):
        root=await self.results.get(context['run_id'],context['generation'],'PAPER_RUNTIME',include_series=True)
        if root is None:return None,'RECONCILED_PAPER_WINDOW_REQUIRED'
        metadata=root['metadata']
        if (metadata.get('clock_evidence')!='WALL_CLOCK_ONLY' or metadata.get('actual_session_count',0)<3
                or metadata.get('reconciled') is not True or metadata.get('feedback_allowed') is not True
                or metadata.get('scope')!='OWNED_SYNTHETIC_PAPER_RUNTIME'
                or metadata.get('feedback_scope')!='RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT'
                or metadata.get('real_alpha_qualified') is not False or metadata.get('live_qualified') is not False):
            return None,'ACTUAL_RECONCILED_RUNTIME_REQUIRED'
        report=await self.runtime.reconcile(context['run_id'])
        binding=report['binding'];pool=await self.repository.pool()
        async with pool.acquire() as c,c.transaction():
            await self.repository.fence(c,context['_lease']['dispatch_id'],context['_lease']['token'])
            binding=await self.runtime.router.authority(c,str(binding['binding_id']))
            resumed=await c.fetchval("select max(created_at) from workflow.paper_binding_commands where binding_id=$1 and state_changed and action='RESUME'",binding['binding_id'])
            threshold=max(binding['created_at'],binding['effective_from'],resumed or binding['created_at'])
            calendar=binding['body']['source_proof']['calendar']
            expected=await c.fetch('''select trading_date,open_at,close_at from market.market_calendar_sessions
                where calendar_id=$1 and calendar_version=$2 and is_trading_day and open_at>=$3 and close_at<=clock_timestamp()
                order by open_at limit $4''',calendar['market_calendar_id'],calendar['version'],threshold,MINIMUM_SESSIONS)
            now=await c.fetchval('select clock_timestamp()')
        selected=[row for row in report['sessions'] if row['open_time']>=threshold][:MINIMUM_SESSIONS]
        reason=window_reason(binding,expected,selected,now)
        if reason:return None,reason
        if metadata['bundle_hash']!=binding['bundle_hash'] or metadata['binding_id']!=str(binding['binding_id']):
            raise WorkflowConflict('Runtime feedback parent bundle differs')
        for session in selected:
            point=await self.results.analytics.read_points(str(session['projection_id']),'sessions',0,1)
            if point!=[session['receipt']]:raise ValueError('RUNTIME_SESSION_PROJECTION_DIFFERS')
        target=await pool.fetchrow('select * from workflow.paper_targets where target_id=$1::uuid',selected[-1]['receipt']['target']['target_id'])
        if (target is None or target['binding_id']!=binding['binding_id'] or target['decision_open']!=selected[-1]['open_time']
                or canonical_hash(decoded(target['body']))!=target['body_hash']):raise ValueError('RUNTIME_DECISION_SNAPSHOT_REQUIRED')
        snapshot,rows=await self.snapshots.read_rows(str(target['snapshot_id']),DataUse.FACTOR)
        await self.snapshots.authorize(str(target['snapshot_id']),DataUse.BACKTEST)
        if rows[-1]['open_time']!=selected[-1]['open_time'].isoformat():raise ValueError('RUNTIME_KNOWN_PREFIX_CHANGED')
        indices={row['open_time']:index for index,row in enumerate(rows)}
        segment={'start':indices[selected[0]['open_time'].isoformat()],'stop':indices[selected[-1]['open_time'].isoformat()]}
        if segment['stop']-segment['start']+1!=MINIMUM_SESSIONS:raise ValueError('RUNTIME_PREFIX_HAS_GAPS')
        fills=sum(selected[0]['open_time']<=row['execution_bar_open']<=selected[-1]['open_time'] for row in report['fills'])
        design=await StudyDesignService(self.repository,self.snapshots).get(context['run_id'])
        roles=await role_result(self.repository,self.results,context['run_id'],binding['generation'])
        bundle={'bundle_hash':binding['bundle_hash'],'body':binding['bundle_body']}
        body={'version':'workflow-runtime-feedback-plan-v1','parent_bundle_hash':binding['bundle_hash'],
            'runtime_result_hash':root['result_hash'],'known_snapshot_id':snapshot['snapshot_id'],
            'known_snapshot_hash':snapshot['snapshot_hash'],'selection':contrast_role(bundle,roles['body']),
            'segment':segment,'actual_fill_count':fills,'actual_session_count':len(selected),
            'session_refs':[{'session_id':str(row['session_id']),'receipt_hash':row['receipt_hash']} for row in selected],
            'scope':'RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT','known_data_status':'EXPOSED_NOW_NOT_UNSEEN',
            'real_alpha_qualified':False,'live_qualified':False}
        return {'body':body,'binding':binding,'root':root,'rows':rows,'design':design,'bundle':bundle},None

    async def execute(self,context):
        try:evidence,reason=await self.evidence(context)
        except (DataUseDeniedError,PaperAdmissionDenied):return StageResult(disposition='WAIT',reason='RUNTIME_FEEDBACK_CURRENT_AUTHORITY_REQUIRED')
        except ValueError:return StageResult(disposition='WAIT',reason='RUNTIME_FEEDBACK_DATA_OR_RECONCILIATION_REQUIRED')
        if reason:return StageResult(disposition='OBSERVE',reason=reason)
        body=evidence['body'];saved=await self.plan(context['run_id'])
        if saved is None:
            async with (await self.repository.pool()).acquire() as c,c.transaction():
                await self.repository.fence(c,context['_lease']['dispatch_id'],context['_lease']['token'])
                await self.runtime.router.authority(c,str(evidence['binding']['binding_id']))
                run=await c.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
                if (run['stage']!='RECONCILIATION' or run['generation']!=context['generation']
                        or str(run['current_step_id'])!=context['step_id'] or run['state'] not in {'RUNNING','PAUSED'}):
                    raise WorkflowConflict('Runtime feedback stage is no longer current')
                await c.execute('''insert into workflow.runtime_feedback_plans(run_id,binding_id,runtime_result_id,snapshot_id,body,body_hash)
                    values($1::uuid,$2,$3::uuid,$4::uuid,$5::jsonb,$6)''',context['run_id'],evidence['binding']['binding_id'],
                    evidence['root']['result_id'],body['known_snapshot_id'],json.dumps(body),canonical_hash(body))
            saved=await self.plan(context['run_id'])
        if saved['body_hash']!=canonical_hash(body):return StageResult(disposition='WAIT',reason='RUNTIME_FROZEN_WINDOW_REVIEW_REQUIRED')
        contrast=await self.results.get(context['run_id'],context['generation'],'RUNTIME_CONTRAST')
        if contrast is None:
            payload={'operation':'RUNTIME','bundle':evidence['bundle'],'plan':evidence['design']['plan'],
                'rows':evidence['rows'],'segment':body['segment'],'selection':body['selection']}
            if not await admit_backtests(self.repository,context,'RUNTIME',2,canonical_hash(payload),evidence['design']['plan']):
                return StageResult(disposition='OBSERVE',reason='RUNTIME_CONTRAST_BUDGET_EXHAUSTED')
            directory=Path(os.getenv('WORKFLOW_COMPUTE_DIR',str(Path(__file__).resolve().parents[3]/'var/workflow-compute')))/new_uuid7()
            result=await compute_backtests(context['run_id'],payload,directory)
            result.update(feedback_plan_hash=saved['body_hash'],actual_fill_count=body['actual_fill_count'],
                decision=decision(result,actual_fill_count=body['actual_fill_count']))
            contrast=await self.results.save(context,'RUNTIME_CONTRAST',result)
        if contrast['projection_state']!='READY':return StageResult(disposition='WAIT',reason='RUNTIME_CONTRAST_PROJECTION_PENDING')
        contrast=await self.results.get(context['run_id'],context['generation'],'RUNTIME_CONTRAST',include_series=True)
        if contrast['metadata']['feedback_plan_hash']!=saved['body_hash']:raise WorkflowConflict('Runtime contrast plan differs')
        action=contrast['metadata']['decision']['action']
        references={'runtime_feedback_plan_hash':saved['body_hash'],'runtime_contrast_result_id':contrast['result_id']}
        if action!='OBSERVE':
            from platforms.workflow_hub.application.runtime_successors import RuntimeSuccessors
            successors=RuntimeSuccessors(self.repository)
            try:child,reason=await successors.spawn(context,saved,contrast)
            finally:await successors.close()
            if reason:return StageResult(disposition='OBSERVE',reason=reason,references=references)
            references['successor_run_id']=child
        return StageResult(disposition='ADVANCE',reason=contrast['metadata']['decision']['reason'] if action=='OBSERVE'
            else 'RUNTIME_SUCCESSOR_RESEARCH_CREATED',references=references)

    async def close(self):await self.runtime.close();await self.results.close()
