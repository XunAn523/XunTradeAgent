"""Controlled successor prerequisites exercise research, not elapsed runtime admission."""
import json
import asyncio
from datetime import datetime,timezone

import pytest

from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.application.campaign_budget import CampaignBudget
from platforms.workflow_hub.application.model_proposals import ProposalService
from platforms.workflow_hub.application.runtime_successors import RuntimeSuccessors
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.contracts import WorkflowRequest
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.workflow_support import FixtureProposalProvider,technical_pipeline,pump_until
from scripts.synthetic_paper_feed import closed_bars


class TwoPerRole(FixtureProposalProvider):
    @staticmethod
    def proposals():
        base=FixtureProposalProvider.proposals()
        return {'proposals':base['proposals']+[{**item,'formula':'('+item['formula']+') + ctx.close(0) / ctx.sma(7)'} for item in base['proposals']]}


@pytest.mark.parametrize('action',['FACTOR_SEARCH','COMBINATION'])
async def test_child_research_retains_formulas_refits_new_train_and_never_reuses_old_holdout(action,dispatch_environment,tmp_path,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'));monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    async with technical_pipeline(dispatch_environment,tmp_path,TwoPerRole()) as f:
        admitted=await pump_until(f,'PAPER_RUNNING',generation=None);pool=await f.repo.pool()
        original=f.run
        # The fixture deliberately uses the original two-component candidate
        # to test refitting, even if the admitted strategy was refined later.
        assert admitted['generation']>=0
        assert await pool.fetchval('select count(*) from workflow.paper_bindings where run_id=$1::uuid',original['run_id'])==1
        parents=await f.research.bundles(original['run_id'],0)
        parent=next(item for item in parents if len(item['body']['combination']['descriptor']['roles']['STOP_LOSS'])==2)
        roles=await f.results.get(original['run_id'],0,'ROLE_EVALUATION',include_series=True)
        chosen={item['candidate_hash'] for item in parent['body']['candidates']}
        source=[{key:item[key] for key in ('role','name','hypothesis','formula')} for item in roles['metadata']['candidates'] if item['candidate_hash'] in chosen]
        bars=closed_bars(datetime.now(timezone.utc))[-330:]
        snapshot=await f.snapshots.create(SnapshotRequest('parquet_replay',bars[0].instrument_id,CanonicalTimeframe.D1,min_bars=330,max_bars=330),
            idempotency_key='controlled-new-known-prefix',frozen_history=HistoryRead(bars,{row.open_time.isoformat():row.revision for row in bars},
                {'AVAILABLE':330},'CONTROLLED_SUCCESSOR_PREREQUISITE_NOT_RUNTIME'))
        child=await f.repo.create(WorkflowRequest(instrument_id=bars[0].instrument_id,snapshot_id=snapshot['snapshot_id'],mode='synthetic_paper'),'controlled-runtime-child')
        body={'version':'workflow-runtime-successor-v1','evidence':'CONTROLLED_SUCCESSOR_RESEARCH_PREREQUISITE_NOT_ACTUAL_RUNTIME',
            'action':action,'target_role':'STOP_LOSS','source_proposals':source,'parent_combination':parent['body']['combination'],
            'parent_role_result_hash':roles['result_hash'],'parent_model_call_id':roles['metadata']['model_call_id'],
            'known_snapshot_id':snapshot['snapshot_id'],'known_snapshot_hash':snapshot['snapshot_hash'],
            'mapping_policy':'REFIT_ON_NEW_CHILD_TRAIN_ONLY_PARENT_RUNNING_MAPPINGS_UNCHANGED','feedback':{
                'action':action,'target_role':'STOP_LOSS','scope':'CONTROLLED_RUNTIME_ROUTING_FIXTURE','real_alpha_qualified':False}}
        await pool.execute('''insert into workflow.runtime_successors(parent_run_id,child_run_id,contrast_result_id,body,body_hash)
            values($1::uuid,$2::uuid,$3::uuid,$4::jsonb,$5)''',original['run_id'],child['run_id'],roles['result_id'],json.dumps(body),canonical_hash(body))
        # This explicit operator acceptance membership is not runtime permission.
        await CampaignBudget(f.repo).link_acceptance(original['run_id'],child['run_id'],'USER_CONTROLLED_PIPELINE_BUDGET')
        from platforms.workflow_hub.application.data_delivery import DataDeliveryService
        from platforms.workflow_hub.domain.contracts import Stage
        f.stage_handlers.update({Stage.DATA_CHECK:DataDeliveryService(f.repo,f.snapshots).execute,
            Stage.RESEARCH_DESIGN:StudyDesignService(f.repo,f.snapshots).execute})
        class ChangedTarget(FixtureProposalProvider):
            @staticmethod
            def proposals():
                result=FixtureProposalProvider.proposals()
                for item in result['proposals']:
                    item['formula']='ctx.rsi(7) / 100 + ctx.close(0) / ctx.sma(11)' if item['role']=='STOP_LOSS' else 'ctx.close(0)'
                return result
        child_provider=ChangedTarget();service=ProposalService(f.repo,f.snapshots,child_provider)
        f.stage_handlers[Stage.FACTOR_SEARCH]=service.stage
        from platforms.workflow_hub.application.worker import WorkflowWorker
        f.handlers['workflow']=WorkflowWorker(f.repo,f.stage_handlers).execute
        f.handlers['model-proposal']=service.execute
        calls_before=await pool.fetchval('select count(*) from workflow.model_calls')
        f.run=child
        await pump_until(f,'ASSEMBLY_BACKTEST')
        design=await StudyDesignService(f.repo,f.snapshots).get(child['run_id'])
        assert design['plan']['research_prefix_stop']==330
        assert design['plan']['segments']['holdout']['start']>330
        _,training=await StudyDesignService(f.repo,f.snapshots).model_input(child['run_id'])
        assert len(training)==design['plan']['segments']['train']['stop']
        evaluated=await f.results.get(child['run_id'],0,'ROLE_EVALUATION',include_series=True)
        for candidate in evaluated['metadata']['candidates']:
            if action=='COMBINATION' or candidate['role']!='STOP_LOSS':
                assert any(candidate['formula']==item['formula'] and candidate['role']==item['role'] for item in source)
            assert candidate['mapping']['fit_stop']==design['plan']['segments']['train']['stop']
        combination=await f.combinations.get(child['run_id'],0)
        assert len(combination['body']['combinations'])==1
        if action=='COMBINATION':
            assert child_provider.calls==0 and await pool.fetchval('select count(*) from workflow.model_calls')==calls_before
            assert evaluated['metadata']['proposal_origin']=='FROZEN_PARENT_COMPONENTS' and evaluated['metadata']['model_call_id'] is None
            changed=combination['body']['combinations'][0]['descriptor']['roles']
            previous=body['parent_combination']['descriptor']['roles']
            assert [entry['weight'] for entry in changed['STOP_LOSS']]!=[entry['weight'] for entry in previous['STOP_LOSS']]
            for role in changed:
                if role!='STOP_LOSS':assert [entry['weight'] for entry in changed[role]]==[entry['weight'] for entry in previous[role]]
        else:
            assert child_provider.calls==1
            call=await service.get(child['run_id'],0)
            prompt=json.loads(call['prompt'])
            assert prompt['authorized_runtime_feedback']==body['feedback'] and prompt['holdout_values']=='NOT_PROVIDED'
        assert await pool.fetchval('select count(*) from workflow.model_grants')==1
        assert await pool.fetchval('select count(*) from trading.orders')==0
        assert (await f.repo.get_run(original['run_id']))['stage']=='PAPER_RUNNING'
        await pump_until(f,'ATTRIBUTION')
        backtest=await f.results.get(child['run_id'],0,'BUNDLE_BACKTEST',include_series=True)
        assert backtest['projection_state']=='READY' and backtest['body']['series']
        assert await pool.fetchval("select sum(trial_count) from workflow.backtest_admissions where run_id=$1::uuid and kind='RESEARCH'",child['run_id'])==2
        assert await pool.fetchval("select count(*) from workflow.backtest_admissions where run_id=$1::uuid and kind='INDEPENDENT'",child['run_id'])==0


async def test_controlled_history_cannot_create_runtime_successor(fresh_database_url):
    from platforms.workflow_hub.adapters.repository import WorkflowRepository
    repo=WorkflowRepository(fresh_database_url);service=RuntimeSuccessors(repo)
    try:
        with pytest.raises(ValueError,match='Actual scoped'):
            await service.spawn({'run_id':'not-authorized'},
                {'body':{'actual_session_count':0}},{'metadata':{'decision':{'action':'FACTOR_SEARCH'}}})
        assert await (await repo.pool()).fetchval('select count(*) from workflow.runs')==0
    finally:await service.close();await repo.close()


@pytest.mark.parametrize('resource',['available','activities','requests'])
async def test_successor_transaction_is_idempotent_after_explicit_controlled_evidence_prerequisite(dispatch_environment,tmp_path,monkeypatch,resource):
    """Substitute upstream proof only; this is not actual-date acceptance."""
    from platforms.workflow_hub.application.runtime_feedback import RuntimeFeedbackService
    from platforms.workflow_hub.domain.contracts import Stage
    from tests.integration.test_quant_workflow_repository import grant
    from tests.integration.test_kafka_dispatch import kafka_delivery
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'objects'));monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    async with technical_pipeline(dispatch_environment,tmp_path) as f:
        await pump_until(f,'PAPER_RUNNING');pool=await f.repo.pool()
        binding=await f.admission.get(f.run['run_id'])
        # Fresh lab clocks can briefly straddle the immutable qualification's
        # real valid_from. Wait for authority time; never move its boundary.
        for attempt in range(40):
            if await pool.fetchval("select clock_timestamp()>=valid_from+interval '200 milliseconds' and clock_timestamp()<valid_to from workflow.bundle_qualifications where run_id=$1::uuid",f.run['run_id']):break
            await asyncio.sleep(.05)
        else:raise AssertionError('CONTROLLED_FIXTURE_CURRENT_QUALIFICATION_REQUIRED')
        selected=await f.independent.selection(f.run['run_id'])
        design=await StudyDesignService(f.repo,f.snapshots).get(f.run['run_id'])
        before=await pool.fetchrow('select * from workflow.model_grants')
        async with pool.acquire() as c,c.transaction():
            await f.repo._new_step(c,f.run['run_id'],0,Stage.RECONCILIATION,dispatch=True)
            await c.execute("update workflow.runs set state='QUEUED' where run_id=$1::uuid",f.run['run_id'])
        owned=await grant(f.repo,f.run['run_id']);context=await f.repo.begin(owned)
        context['_lease']={'dispatch_id':str(owned['dispatch_id']),'token':str(owned['lease_token'])}
        body={'version':'CONTROLLED_UPSTREAM_PREREQUISITE_NOT_OBSERVED_DATES','scope':'OWNED_SYNTHETIC_PAPER_RUNTIME',
            'clock_evidence':'WALL_CLOCK_ONLY','actual_session_count':3,'reconciled':True,'feedback_allowed':True,
            'feedback_scope':'RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT','real_alpha_qualified':False,'live_qualified':False,
            'binding_id':binding['binding_id'],'bundle_hash':selected['bundle_hash'],'series':{}}
        root=await f.results.save(context,'PAPER_RUNTIME',body)
        task=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",root['projection_id'])
        worker,_=await kafka_delivery(dispatch_environment,'projection',str(task),f.results.analytics.project);await worker.repository.close()
        gate=RuntimeFeedbackService(f.repo,f.snapshots)
        try:
            evidence,reason=await gate.evidence(context)
            assert evidence is None and reason=='RUNTIME_FEEDBACK_MORE_SESSIONS_REQUIRED'
        finally:await gate.close()
        plan_body={'version':'CONTROLLED_TRANSACTION_PREREQUISITE','scope':'RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT',
            'actual_session_count':3,'known_data_status':'EXPOSED_NOW_NOT_UNSEEN','runtime_result_hash':root['result_hash'],
            'parent_bundle_hash':selected['bundle_hash'],'known_snapshot_id':design['snapshot_id'],'known_snapshot_hash':design['snapshot_hash']}
        await pool.execute('''insert into workflow.runtime_feedback_plans(run_id,binding_id,runtime_result_id,snapshot_id,body,body_hash)
            values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5::jsonb,$6)''',f.run['run_id'],binding['binding_id'],root['result_id'],design['snapshot_id'],json.dumps(plan_body),canonical_hash(plan_body))
        contrast=await f.results.save(context,'RUNTIME_CONTRAST',{'version':'CONTROLLED_TRANSACTION_PREREQUISITE','feedback_plan_hash':canonical_hash(plan_body),
            'decision':{'action':'FACTOR_SEARCH','target_role':'STOP_LOSS','scope':'RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT','real_alpha_qualified':False},'series':{}})
        task=await pool.fetchval("select dispatch_id from core.dispatch_tasks where kind='projection' and aggregate_id=$1",contrast['projection_id'])
        worker,_=await kafka_delivery(dispatch_environment,'projection',str(task),f.results.analytics.project);await worker.repository.close()
        plan={**dict(await pool.fetchrow('select * from workflow.runtime_feedback_plans where run_id=$1::uuid',f.run['run_id'])),'body':plan_body}
        if resource!='available':
            from platforms.workflow_hub.application.pa_accounts import provision
            from platforms.workflow_hub.application.pa_plans import PAPlans
            from platforms.workflow_hub.application.pa_model_budget import PAModelBudget
            from platforms.workflow_hub.application.pa_inputs import account_context
            from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
            from platforms.shared.kernel.ids import new_uuid7
            from platforms.workflow_hub.domain.model_proposals import PRICE_POLICY
            pa=PAPlans(dispatch_environment)
            try:
                account=await provision(pa,'EQUITY:CN.SSE:600519','controlled-counter-only-pa')
                async with pool.acquire() as c,c.transaction():ctx=await account_context(c,account,'EQUITY:CN.SSE:600519')
                for index in range(2 if resource=='activities' else 1):
                    identifier=new_uuid7();request={'fixture':'CONTROLLED_SHARED_COUNTER_NOT_EXECUTION'}
                    await pool.execute('''insert into pa.runs(run_id,tenant_id,idempotency_key,request,request_hash,account_id,snapshot_id,snapshot_hash,
                        account_context,account_context_hash,model_configuration_hash,prompt_version,state)
                        values($1::uuid,$2::uuid,$1,$3::jsonb,$4,$5::uuid,$6::uuid,$7,$8::jsonb,$9,$10,'controlled-counter-v1','ANALYZING')''',
                        identifier,LOCAL_TENANT_ID,json.dumps(request),canonical_hash(request),account,design['snapshot_id'],design['snapshot_hash'],json.dumps(ctx),canonical_hash(ctx),'f'*64)
                    async with pool.acquire() as c,c.transaction():await PAModelBudget.authorize_in(c,identifier,f.run['run_id'],'USER_CONTROLLED_PIPELINE_BUDGET','controlled-fixture')
                if resource=='requests':
                    # Seven A counters plus one unresolved B call consume all
                    # eight requests; no physical model network is contacted.
                    for index in range(6):
                        prompt={'fixture':'CONTROLLED_CANCELLED_COUNTER','index':index}
                        await pool.execute('''insert into workflow.model_calls(call_id,run_id,grant_id,generation,provider_id,model,configuration_hash,
                            price_policy,prompt,prompt_hash,origin,state,reservation_cny,cost_upper_cny)
                            values($1::uuid,$2::uuid,$3,100+$4,'controlled-fixture','fixture-model',$5,$6::jsonb,$7::jsonb,$8,'DETERMINISTIC_FIXTURE','CANCELLED',2.02,0)''',
                            new_uuid7(),f.run['run_id'],before['grant_id'],index,'f'*64,json.dumps(PRICE_POLICY),json.dumps(prompt),canonical_hash(prompt))
                    async with pool.acquire() as c,c.transaction():
                        await c.execute('update workflow.model_grants set reserved_cny=reserved_cny+2.02 where grant_id=$1',before['grant_id'])
                        await c.execute('''insert into pa.model_calls(call_id,run_id,grant_id,stage,request_hash,origin,price_policy,state,reservation_cny,error_code)
                            values($1::uuid,$2::uuid,$3,'DIAGNOSIS',$4,'DETERMINISTIC_FIXTURE',$5::jsonb,'UNKNOWN',2.02,'CONTROLLED_UNKNOWN_COUNTER')''',
                            new_uuid7(),identifier,before['grant_id'],'b'*64,json.dumps(PRICE_POLICY))
                before=await pool.fetchrow('select * from workflow.model_grants')
            finally:await pa.close()
        service=RuntimeSuccessors(f.repo)
        try:
            child,reason=await service.spawn(context,plan,contrast)
            repeated,again=await service.spawn(context,plan,contrast)
            if resource!='available':
                expected='RUNTIME_SUCCESSOR_ACTIVITY_LIMIT' if resource=='activities' else 'RUNTIME_SUCCESSOR_MODEL_BUDGET_EXHAUSTED'
                assert child is repeated is None and reason==again==expected
                assert await pool.fetchval('select count(*) from workflow.runtime_successors')==0
                assert await pool.fetchval('select count(*) from workflow.runs')==1
                assert await pool.fetchval('select count(*) from workflow.campaign_members')==1
                assert before==await pool.fetchrow('select * from workflow.model_grants')
                if resource=='requests':assert await pool.fetchval("select count(*) from pa.model_calls where state='UNKNOWN'")==1
                return
            assert child==repeated and reason is again is None
            assert await pool.fetchval('select count(*) from workflow.runtime_successors')==1
            assert await pool.fetchval('select count(*) from workflow.model_grants')==1
            assert await pool.fetchval('select count(*) from workflow.campaign_members')==2
            assert before==await pool.fetchrow('select * from workflow.model_grants')
            assert (await f.repo.get_run(child))['stage']=='DATA_CHECK'
            assert await pool.fetchval('select count(*) from trading.orders')==0
        finally:await service.close()
