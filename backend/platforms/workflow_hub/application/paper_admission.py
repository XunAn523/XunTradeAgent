import json

from platforms.data_hub.domain.data_use import DataUse,DataUseDeniedError
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.adapters.research_results import ResearchResults
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.application.independent_validation import IndependentValidationService
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.contracts import StageResult
from platforms.workflow_hub.domain.paper_admission import PAPER_TARGET_POLICY,qualification_for_paper,PaperAdmissionDenied
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig


class BundlePaperAdmission:
    def __init__(self,repository,snapshots):
        self.repository,self.snapshots=repository,snapshots
        self.independent=IndependentValidationService(repository,snapshots)
        self.results=ResearchResults(repository)

    async def get(self,run_id):
        row=await (await self.repository.pool()).fetchrow('select * from workflow.paper_bindings where run_id=$1::uuid',run_id)
        if row is None:return None
        body=decoded(row['body'])
        if canonical_hash(body)!=row['body_hash']:raise WorkflowConflict('Workflow Paper binding integrity check failed')
        return {**dict(row),'binding_id':str(row['binding_id']),'account_id':str(row['account_id']),
            'bundle_id':str(row['bundle_id']),'qualification_id':str(row['qualification_id']),'seed_snapshot_id':str(row['seed_snapshot_id']),'body':body}

    async def execute(self,context):
        from apps.workflow_service.bootstrap import paper_enabled
        if not paper_enabled():return StageResult(disposition='WAIT',reason='WORKFLOW_PAPER_DEPLOYMENT_REQUIRED')
        if context['request'].mode!='synthetic_paper':raise WorkflowConflict('Research activities cannot bind a Paper account')
        selected=await self.independent.selection(context['run_id'])
        qualification=await self.independent.get(context['run_id'])
        if selected is None or qualification is None:return StageResult(disposition='WAIT',reason='BUNDLE_INDEPENDENT_QUALIFICATION_REQUIRED')
        design=await StudyDesignService(self.repository,None).get(context['run_id'])
        delivery=await DataDeliveryService(self.repository,None).get(context['run_id'])
        if (design['scope']!='SYNTHETIC_TECHNICAL' or design['holdout_bundle_hash']!=selected['bundle_hash']
                or delivery['delivery']['data_origin']!='OWNED_SYNTHETIC'):
            return StageResult(disposition='WAIT',reason='OWNED_SYNTHETIC_BUNDLE_REQUIRED')
        seed_id,seed_hash=design['snapshot_id'],design['snapshot_hash']
        future=None
        if design['plan'].get('future_holdout'):
            future=await self.independent.future.get(context['run_id'])
            if future is None or future['snapshot_id'] is None:return StageResult(disposition='WAIT',reason='FUTURE_INDEPENDENT_INPUT_REQUIRED')
            seed_id,seed_hash=future['snapshot_id'],future['snapshot_hash']
        try:
            snapshot,rows=await self.snapshots.read_rows(seed_id,DataUse.PAPER)
            await self.snapshots.authorize(seed_id,DataUse.FACTOR)
            await self.snapshots.authorize(seed_id,DataUse.ORDER_INTENT)
        except DataUseDeniedError:return StageResult(disposition='WAIT',reason='PAPER_SOURCE_USE_DENIED')
        if snapshot['snapshot_hash']!=seed_hash or rows[-1]['source']!={
                'provider_id':'parquet_replay','provider_schema_version':'SYNTHETIC_PAPER_V1',
                'mapping_version':'synthetic-daily-v1','transformer_version':'synthetic-daily-v1'}:
            raise WorkflowConflict('Paper seed source differs from its owned synthetic proof')
        verified=await self.results.get(context['run_id'],context['generation'],'INDEPENDENT_BUNDLE',include_series=True)
        from platforms.workflow_hub.domain.independent import verified_holdout
        if (verified['result_hash']!=qualification['independent_result_hash']
                or qualification['bundle_id']!=selected['bundle_id'] or qualification['passed'] is not True
                or not verified_holdout(selected,design,verified['body'])):
            raise WorkflowConflict('Paper qualification report differs from the fixed result')
        if future and (verified['metadata'].get('input_snapshot_hash')!=seed_hash
                or verified['metadata'].get('future_input_manifest_hash')!=future['manifest_hash']):
            raise WorkflowConflict('Paper future input differs from independent qualification')
        configuration=ExecutionConfig.model_validate(selected['body']['execution']).model_dump(mode='json')
        body={'version':'workflow-paper-binding-v1','policy':PAPER_TARGET_POLICY,'bundle_hash':selected['bundle_hash'],
            'qualification_id':qualification['qualification_id'],'independent_result_hash':verified['result_hash'],
            'execution_config':configuration,'source_proof':snapshot['provenance'],'seed_snapshot_hash':snapshot['snapshot_hash']}
        if future and future['manifest']['clock_evidence']!='WALL_CLOCK_ONLY':body['clock_evidence']=future['manifest']['clock_evidence']
        async with (await self.repository.pool()).acquire() as connection,connection.transaction():
            await self.repository.fence(connection,context['_lease']['dispatch_id'],context['_lease']['token'])
            from platforms.data_hub.application.data_policy import resolve_profile
            from platforms.data_hub.domain.data_use import require_data_use
            profile=await resolve_profile(connection,snapshot['provenance']['provider_id'],'EQUITY')
            for use in (DataUse.FACTOR,DataUse.PAPER,DataUse.ORDER_INTENT):
                require_data_use(snapshot['provenance']['provider_id'],use,profile=profile,frozen=snapshot['provenance']['data_use'])
            await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))',
                'workflow-paper-series:'+snapshot['provenance']['provider_id']+':'+context['request'].instrument_id+':1d')
            await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','workflow-bundle-authority:'+selected['bundle_id'])
            run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
            if (run['generation']!=context['generation'] or str(run['current_step_id'])!=context['step_id']
                    or run['stage']!='PAPER_ADMISSION' or run['state'] not in {'RUNNING','PAUSED'}):raise WorkflowConflict('Paper admission stage no longer current')
            current=await connection.fetchrow('''select q.*,clock_timestamp() as checked_at,
                exists(select 1 from workflow.bundle_revocations r where r.bundle_id=q.bundle_id) as revoked
                from workflow.bundle_qualifications q where qualification_id=$1::uuid for share''',qualification['qualification_id'])
            try:qualification_for_paper(dict(current),current['checked_at'])
            except PaperAdmissionDenied as error:
                if current['valid_from']>current['checked_at'] and not current['revoked']:
                    await self.repository.enqueue_in(connection,'workflow-wake',context['run_id'],'qualification-time:'+qualification['qualification_id'],{
                        'run_id':context['run_id'],'stage':'PAPER_ADMISSION','generation':context['generation'],
                        'projection_id':verified['projection_id'],'not_before':current['valid_from'].isoformat()})
                return StageResult(disposition='WAIT',reason=str(error))
            marker=await connection.fetchrow('select database_name,data_label from core.synthetic_paper_trial where singleton')
            if (marker is None or marker['database_name']!=await connection.fetchval('select current_database()')
                    or marker['data_label']!=PAPER_TARGET_POLICY['data_label']):raise WorkflowConflict('Paper database ownership marker differs')
            previous=await connection.fetchrow('select * from workflow.paper_bindings where run_id=$1::uuid',context['run_id'])
            if previous:
                if previous['body_hash']!=canonical_hash(body):raise WorkflowConflict('Existing Paper admission cannot be reconfigured')
            else:
                if await connection.fetchval("select count(*) from workflow.paper_bindings where provider_id=$1 and instrument_id=$2 and timeframe='1d' and state<>'REVOKED'",
                        snapshot['provenance']['provider_id'],context['request'].instrument_id)>=10:
                    return StageResult(disposition='WAIT',reason='PAPER_SERIES_ACCOUNT_CAPACITY_REACHED')
                account_id,binding_id=new_uuid7(),new_uuid7()
                created=await connection.execute('''insert into trading.accounts(account_id,tenant_id,principal_id,broker_id,account_label,base_currency,state)
                    select $1::uuid,a.tenant_id,a.principal_id,'paper_simulator',$2,'CNY','ACTIVE' from trading.accounts a
                    join trading.broker_definitions d using(broker_id)
                    where a.account_id='00000000-0000-0000-0000-000000000010' and a.tenant_id=$3::uuid
                    and a.state='ACTIVE' and d.state='ENABLED' and d.execution_mode='PAPER' ''',account_id,
                    '模拟数据 · 工作流 A '+context['run_id'],LOCAL_TENANT_ID)
                if created!='INSERT 0 1':raise WorkflowConflict('An active owned Paper principal is required')
                cash=ExecutionConfig.model_validate(configuration).initial_cash
                await connection.execute("insert into trading.account_balances(account_id,currency,available_cash,reserved_cash) values($1::uuid,'CNY',$2,0)",account_id,cash)
                await connection.execute('''insert into trading.cash_ledger_entries(entry_id,account_id,currency,entry_type,amount,reference_type,reference_id,occurred_at)
                    values($1::uuid,$2::uuid,'CNY','OPENING_BALANCE',$3,'ACCOUNT_OPENING',$4,clock_timestamp())''',new_uuid7(),account_id,cash,account_id)
                await connection.execute("insert into trading.paper_execution_profiles(account_id,revision,rules,state) values($1::uuid,1,$2::jsonb,'ACTIVE')",account_id,json.dumps(configuration))
                await connection.execute('''insert into workflow.paper_bindings(binding_id,run_id,qualification_id,bundle_id,account_id,
                    seed_snapshot_id,seed_snapshot_hash,provider_id,instrument_id,timeframe,body,body_hash,state)
                    values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5::uuid,$6::uuid,$7,$8,$9,'1d',$10::jsonb,$11,$12)''',binding_id,context['run_id'],
                    qualification['qualification_id'],selected['bundle_id'],account_id,seed_id,snapshot['snapshot_hash'],
                    snapshot['provenance']['provider_id'],context['request'].instrument_id,json.dumps(body),canonical_hash(body),'PAUSED' if run['state']=='PAUSED' else 'ACTIVE')
        binding=await self.get(context['run_id'])
        return StageResult(disposition='ADVANCE',reason='DEDICATED_SYNTHETIC_PAPER_ACCOUNT_BOUND',references={
            'binding_id':binding['binding_id'],'binding_hash':binding['body_hash'],'account_id':binding['account_id']})

    async def close(self):await self.results.close();await self.independent.close()
