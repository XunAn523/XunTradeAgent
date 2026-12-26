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
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.contracts import StageResult


class IndependentValidationService:
    def __init__(self,repository,snapshots):
        self.repository,self.snapshots,self.study,self.results=repository,snapshots,StudyDesignService(repository,snapshots),ResearchResults(repository)
        from platforms.workflow_hub.application.future_holdout import FutureHoldouts
        self.future=FutureHoldouts(repository,snapshots)

    async def selection(self,run_id):
        row=await (await self.repository.pool()).fetchrow('''select b.*,s.rationale,s.rationale_hash from workflow.strategy_selections s
            join workflow.strategy_bundles b using(bundle_id) where s.run_id=$1::uuid and b.run_id=s.run_id''',run_id)
        if row is None:return None
        body=decoded(row['body']);rationale=decoded(row['rationale'])
        if canonical_hash(body)!=row['bundle_hash'] or canonical_hash(rationale)!=row['rationale_hash']:
            raise WorkflowConflict('Fixed strategy selection integrity check failed')
        return {**dict(row),'bundle_id':str(row['bundle_id']),'body':body,'rationale':rationale}

    async def _seal(self,context,bundle_hash):
        async with (await self.repository.pool()).acquire() as connection,connection.transaction():
            await self.repository.fence(connection,context['_lease']['dispatch_id'],context['_lease']['token'])
            run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
            if (run['stage']!='INDEPENDENT_VALIDATION' or run['generation']!=context['generation']
                    or str(run['current_step_id'])!=context['step_id'] or run['state'] not in {'RUNNING','PAUSED'}):
                raise WorkflowConflict('No current independent input authority')
            selected=await connection.fetchval('''select b.bundle_hash from workflow.strategy_selections s join workflow.strategy_bundles b using(bundle_id)
                where s.run_id=$1::uuid and b.run_id=s.run_id''',context['run_id'])
            design=await connection.fetchrow('select * from workflow.study_designs where run_id=$1::uuid for update',context['run_id'])
            if design is None or design['scope']!='SYNTHETIC_TECHNICAL' or selected!=bundle_hash:
                raise WorkflowConflict('Independent input requires the frozen whole-bundle selection')
            if design['holdout_bundle_hash'] not in {None,bundle_hash}:raise WorkflowConflict('Holdout is sealed to another bundle')
            if design['holdout_bundle_hash'] is None:
                await connection.execute('''update workflow.study_designs set holdout_bundle_hash=$2,holdout_started_at=clock_timestamp()
                    where run_id=$1::uuid''',context['run_id'],bundle_hash)

    async def input(self,context,bundle_hash):
        await self._seal(context,bundle_hash)
        design=await self.study.get(context['run_id'])
        snapshot,rows=await self.snapshots.read_rows(design['snapshot_id'],DataUse.BACKTEST)
        if snapshot['snapshot_hash']!=design['snapshot_hash']:raise WorkflowConflict('Independent fixed input changed')
        if design['plan'].get('future_holdout'):rows=await self.future.input(context,design,snapshot,rows)
        return design,rows

    async def get(self,run_id):
        row=await (await self.repository.pool()).fetchrow('select * from workflow.bundle_qualifications where run_id=$1::uuid',run_id)
        if row is None:return None
        return {**dict(row),'qualification_id':str(row['qualification_id']),'bundle_id':str(row['bundle_id']),
            'independent_result_id':str(row['independent_result_id'])}

    async def execute(self,context):
        bundle=await self.selection(context['run_id'])
        if bundle is None:return StageResult(disposition='WAIT',reason='FINAL_BUNDLE_SELECTION_REQUIRED')
        design=await self.study.get(context['run_id'])
        if design['plan'].get('future_holdout'):
            from platforms.workflow_hub.application.future_holdout import FutureInputPending
            await self._seal(context,bundle['bundle_hash'])
            try:await self.future.prepare(context,design,bundle['bundle_hash'])
            except FutureInputPending as error:return StageResult(disposition='WAIT',reason=str(error))
            except DataUseDeniedError:return StageResult(disposition='WAIT',reason='FUTURE_DATA_USE_DENIED')
        saved=await self.results.get(context['run_id'],context['generation'],'INDEPENDENT_BUNDLE')
        if saved is None:
            if not await admit_backtests(self.repository,context,'INDEPENDENT',1,bundle['bundle_hash'],design['plan']):
                return StageResult(disposition='NO_QUALIFIED_CANDIDATE',reason='INDEPENDENT_BACKTEST_BUDGET_EXHAUSTED')
            design,rows=await self.input(context,bundle['bundle_hash'])
            payload={'operation':'INDEPENDENT','bundle':{'bundle_hash':bundle['bundle_hash'],'body':bundle['body']},'rows':rows,'plan':design['plan']}
            directory=Path(os.getenv('WORKFLOW_COMPUTE_DIR',str(Path(__file__).resolve().parents[3]/'var/workflow-compute')))/new_uuid7()
            body=await compute_backtests(context['run_id'],payload,directory)
            body.update(plan_hash=design['plan_hash'],snapshot_hash=design['snapshot_hash'],selection_rationale_hash=bundle['rationale_hash'])
            if design['plan'].get('future_holdout'):
                future=await self.future.get(context['run_id'])
                body.update(input_snapshot_id=future['snapshot_id'],input_snapshot_hash=future['snapshot_hash'],future_input_manifest_hash=future['manifest_hash'])
            saved=await self.results.save(context,'INDEPENDENT_BUNDLE',body)
        else:await self.input(context,bundle['bundle_hash'])  # current authority, same sealed input only
        if saved['projection_state']!='READY':return StageResult(disposition='WAIT',reason='INDEPENDENT_PROJECTION_PENDING')
        verified=await self.results.get(context['run_id'],context['generation'],'INDEPENDENT_BUNDLE',include_series=True)
        if verified['metadata']['bundle_hash']!=bundle['bundle_hash'] or verified['metadata']['feedback_allowed'] is not False:
            raise WorkflowConflict('Independent result is not bound to the final strategy')
        from platforms.workflow_hub.domain.independent import verified_holdout
        passed=verified_holdout(bundle,design,verified['body'])
        async with (await self.repository.pool()).acquire() as connection,connection.transaction():
            await self.repository.fence(connection,context['_lease']['dispatch_id'],context['_lease']['token'])
            run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
            if str(run['current_step_id'])!=context['step_id'] or run['state'] not in {'RUNNING','PAUSED'}:
                raise WorkflowConflict('Qualification stage is no longer current')
            previous=await connection.fetchrow('select * from workflow.bundle_qualifications where run_id=$1::uuid',context['run_id'])
            if previous:
                if str(previous['bundle_id'])!=bundle['bundle_id'] or previous['independent_result_hash']!=verified['result_hash']:
                    raise WorkflowConflict('An independent qualification cannot be replaced')
            else:
                await connection.execute('''insert into workflow.bundle_qualifications(qualification_id,run_id,bundle_id,independent_result_id,independent_result_hash,passed,scope)
                    values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5,$6,'SYNTHETIC_PAPER_ONLY')''',new_uuid7(),context['run_id'],bundle['bundle_id'],verified['result_id'],verified['result_hash'],passed)
        qualification=await self.get(context['run_id'])
        return StageResult(disposition='ADVANCE' if passed else 'NO_QUALIFIED_CANDIDATE',
            reason='SYNTHETIC_BUNDLE_INDEPENDENTLY_VERIFIED' if passed else 'INDEPENDENT_BUNDLE_REJECTED',references={
                'qualification_id':qualification['qualification_id'],'bundle_hash':bundle['bundle_hash'],'independent_result_hash':verified['result_hash']})

    async def close(self):await self.results.close();await self.future.close()
