import json
import os
from pathlib import Path

from platforms.data_hub.domain.data_use import DataUse
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.bundle_process import compute_backtests
from platforms.workflow_hub.adapters.research_results import ResearchResults
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.application.combinations import CombinationService
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.application.refinement_plans import role_result
from platforms.workflow_hub.domain.bundles import assemble
from platforms.workflow_hub.domain.qualification_policy import research_count
from platforms.workflow_hub.domain.contracts import StageResult
from platforms.workflow_hub.application.campaign_budget import budget_for


async def admit_backtests(repository,context,kind,count,input_hash,plan):
    stages={'RESEARCH':'ASSEMBLY_BACKTEST','ABLATION':'ATTRIBUTION','INDEPENDENT':'INDEPENDENT_VALIDATION','RUNTIME':'RECONCILIATION'}
    if kind not in stages or str(context['stage'])!=stages[kind] or type(count) is not int or not 1<=count<=24:
        raise WorkflowConflict('Backtest admission kind or count is invalid')
    async with (await repository.pool()).acquire() as connection,connection.transaction():
        await repository.fence(connection,context['_lease']['dispatch_id'],context['_lease']['token'])
        run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
        if (run['generation']!=context['generation'] or str(run['current_step_id'])!=context['step_id']
                or run['state'] not in {'RUNNING','PAUSED'}):raise WorkflowConflict('Backtest admission stage no longer current')
        frozen=await connection.fetchrow('select plan,plan_hash from workflow.study_designs where run_id=$1::uuid',context['run_id'])
        if frozen is None or frozen['plan_hash']!=canonical_hash(plan):raise WorkflowConflict('Backtest budget differs from frozen design')
        if kind in {'RUNTIME','INDEPENDENT'}:
            prior=await connection.fetchrow("select trial_count from workflow.backtest_admissions where run_id=$1::uuid and generation=$2 and kind=$3 and input_hash=$4",context['run_id'],context['generation'],kind,input_hash)
            if prior:
                if prior['trial_count']!=count:raise WorkflowConflict('Backtest admission count changed')
                return True
        consumed=await connection.fetchval('select coalesce(sum(trial_count),0) from workflow.backtest_admissions where run_id=$1::uuid',context['run_id'])
        ceiling=min(24,decoded(frozen['plan'])['limits']['backtests'])-(0 if kind in {'INDEPENDENT','RUNTIME'} else 1)
        if consumed+count>ceiling:return False
        budget=await budget_for(connection,context['run_id'],lock=True)
        if budget:
            total=await connection.fetchval('''select coalesce(sum(a.trial_count),0) from workflow.backtest_admissions a
                join workflow.campaign_members m using(run_id) where m.grant_id=$1''',budget['grant_id'])
            if total+count>budget['max_backtests']:return False
        await connection.execute('''insert into workflow.backtest_admissions(admission_id,run_id,generation,kind,trial_count,input_hash)
            values($1::uuid,$2::uuid,$3,$4,$5,$6)''',new_uuid7(),context['run_id'],context['generation'],kind,count,input_hash)
        return True


class BundleResearchService:
    def __init__(self,repository,snapshots):
        self.repository,self.study,self.results=repository,StudyDesignService(repository,snapshots),ResearchResults(repository)
        self.combinations=CombinationService(repository,snapshots)

    async def bundles(self,run_id,generation):
        rows=await (await self.repository.pool()).fetch('select * from workflow.strategy_bundles where run_id=$1::uuid and generation=$2 order by bundle_hash',run_id,generation)
        output=[]
        for row in rows:
            body=decoded(row['body'])
            if canonical_hash(body)!=row['bundle_hash']:raise WorkflowConflict('Strategy bundle integrity check failed')
            output.append({**dict(row),'bundle_id':str(row['bundle_id']),'combination_set_id':str(row['combination_set_id']),'body':body})
        return output

    async def _assemble(self,context,design):
        combo=await self.combinations.get(context['run_id'],context['generation'])
        roles=await role_result(self.repository,self.results,context['run_id'],context['generation'])
        if combo is None or roles is None:raise WorkflowConflict('Bundle fixed dependencies are missing')
        assembled=assemble(combo['body'],roles['body'],design)
        async with (await self.repository.pool()).acquire() as connection,connection.transaction():
            await self.repository.fence(connection,context['_lease']['dispatch_id'],context['_lease']['token'])
            run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
            if run['generation']!=context['generation'] or str(run['current_step_id'])!=context['step_id'] or run['state'] not in {'RUNNING','PAUSED'}:
                raise WorkflowConflict('Bundle assembly no longer current')
            for item in assembled:
                await connection.execute('''insert into workflow.strategy_bundles(bundle_id,run_id,generation,combination_set_id,bundle_hash,body)
                    values($1::uuid,$2::uuid,$3,$4::uuid,$5,$6::jsonb) on conflict(run_id,generation,bundle_hash) do nothing''',
                    new_uuid7(),context['run_id'],context['generation'],combo['set_id'],item['bundle_hash'],json.dumps(item['body']))
        saved=await self.bundles(context['run_id'],context['generation'])
        if {item['bundle_hash'] for item in saved}!={item['bundle_hash'] for item in assembled}:raise WorkflowConflict('Frozen bundle set changed')
        return saved

    async def execute(self,context):
        design,rows=await self.study.research_input(context['run_id'],use=DataUse.BACKTEST)
        saved=await self.results.get(context['run_id'],context['generation'],'BUNDLE_BACKTEST')
        if saved is None:
            bundles=await self._assemble(context,design)
            payload={'bundles':[{'bundle_hash':item['bundle_hash'],'body':item['body']} for item in bundles],'rows':rows,'plan':design['plan']}
            count=research_count(design['plan'],len(bundles))
            if not await admit_backtests(self.repository,context,'RESEARCH',count,canonical_hash(payload),design['plan']):
                return StageResult(disposition='NO_QUALIFIED_CANDIDATE',reason='BACKTEST_BUDGET_EXHAUSTED')
            directory=Path(os.getenv('WORKFLOW_COMPUTE_DIR',str(Path(__file__).resolve().parents[3]/'var/workflow-compute')))/new_uuid7()
            try:body=await compute_backtests(context['run_id'],payload,directory)
            except ValueError as error:
                if str(error).startswith('BUNDLE_COMPUTE_'):return StageResult(disposition='WAIT',reason='BUNDLE_COMPUTE_REVIEW_REQUIRED')
                raise
            body.update(plan_hash=design['plan_hash'],snapshot_hash=design['snapshot_hash'])
            saved=await self.results.save(context,'BUNDLE_BACKTEST',body)
        if saved['projection_state']!='READY':return StageResult(disposition='WAIT',reason='BUNDLE_BACKTEST_PROJECTION_PENDING')
        await self.results.get(context['run_id'],context['generation'],'BUNDLE_BACKTEST',include_series=True)
        return StageResult(disposition='ADVANCE',reason='BUNDLE_RESEARCH_BACKTESTS_VERIFIED',references={
            'bundle_backtest_result_id':saved['result_id'],'bundle_backtest_result_hash':saved['result_hash']})

    async def close(self):await self.results.close();await self.combinations.close()
