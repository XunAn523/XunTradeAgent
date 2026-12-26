"""Durable paid-call reservation; re-delivery never repeats an in-flight request."""
import json
from decimal import Decimal

from platforms.agent_trading_hub.adapters.llm.http_transport import ModelHttpResponseError
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.contracts import StageResult
from platforms.workflow_hub.domain.model_proposals import ProposalBatch,proposal_payload,request_reservation,usage_upper
from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import DataUse,DataUseDeniedError,require_data_use
from platforms.workflow_hub.application.campaign_budget import billing_overrun,budget_for


class ProposalService:
    def __init__(self, repository, snapshots, provider):
        self.repository,self.study,self.provider=repository,StudyDesignService(repository,snapshots),provider

    async def authorize(self, run_id, authority_key, amount):
        amount=Decimal(str(amount))
        if not amount.is_finite() or not 0<amount<=10 or amount!=amount.quantize(Decimal('0.00000001')):
            raise WorkflowConflict('Model authorization must be in (0,10] CNY with at most eight decimal places')
        async with (await self.repository.pool()).acquire() as connection:
            async with connection.transaction():
                await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','model-authority:'+authority_key)
                previous=await budget_for(connection,run_id)
                if previous is None:previous=await connection.fetchrow('select * from workflow.model_grants where authority_key=$1 or run_id=$2::uuid',authority_key,run_id)
                if previous:
                    if (str(previous['run_id'])!=run_id or previous['authorized_cny']!=amount or previous['provider_id']!=self.provider.provider_id):
                        raise WorkflowConflict('Existing model authority cannot be reassigned or reset')
                    return str(previous['grant_id'])
                identifier=new_uuid7()
                await connection.execute('''insert into workflow.model_grants(grant_id,authority_key,run_id,provider_id,authorized_cny)
                    values($1::uuid,$2,$3::uuid,$4,$5)''',identifier,authority_key,run_id,self.provider.provider_id,amount)
                return identifier

    async def get(self, run_id, generation):
        row=await (await self.repository.pool()).fetchrow('select * from workflow.model_calls where run_id=$1::uuid and generation=$2',run_id,generation)
        if row is None:return None
        response=decoded(row['response'])
        if response is not None and canonical_hash(response)!=row['response_hash']:
            raise WorkflowConflict('Model response integrity check failed')
        return {**dict(row),'call_id':str(row['call_id']),'response':response,'usage':decoded(row['usage'])}

    async def stage(self, context):
        from platforms.workflow_hub.application.runtime_successors import successor_for
        successor=await successor_for(self.repository,context['run_id']) if context['generation']==0 else None
        if successor and successor['body']['action']=='COMBINATION':
            from platforms.workflow_hub.application.role_candidates import RoleCandidateService
            candidates=RoleCandidateService(self.repository,self.study.snapshots)
            proposals={'proposals':successor['body']['source_proposals']}
            try:return await candidates.execute(context,{'call_id':None,'response':proposals,
                'response_hash':canonical_hash(proposals),'origin':'FROZEN_PARENT_COMPONENTS'})
            finally:await candidates.close()
        existing=await self.get(context['run_id'],context['generation'])
        if existing:
            if existing['state']=='SUCCEEDED':
                from platforms.workflow_hub.application.role_candidates import RoleCandidateService
                candidates=RoleCandidateService(self.repository,self.study.snapshots)
                try:return await candidates.execute(context,existing)
                finally:await candidates.close()
            return StageResult(disposition='WAIT',reason='MODEL_'+existing['state'])
        design,rows=await self.study.model_input(context['run_id'])
        closes=[Decimal(row['close']) for row in rows]
        prompt={'contract':'role-proposals-v1','data_origin':'OWNED_SYNTHETIC','scope':'TRAIN_ONLY',
            'design_id':design['design_id'],'plan_hash':design['plan_hash'],'max_lookback':30,
            'training_count':len(rows),'first_close':str(closes[0]),'last_close':str(closes[-1]),
            'minimum_close':str(min(closes)),'maximum_close':str(max(closes)),
            'mean_close':str(sum(closes)/len(closes)),
            'roles':design['plan']['roles'],'holdout_values':'NOT_PROVIDED','goal':'Generate testable causal hypotheses, not investment claims.'}
        if context['generation']:
            from platforms.workflow_hub.application.refinement_plans import get_plan
            refinement=await get_plan(self.repository,context['run_id'],context['generation'])
            if refinement is None or refinement['action']!='FACTOR_SEARCH':raise WorkflowConflict('No fixed factor refinement authority')
            prompt['authorized_research_feedback']=refinement['body']['feedback']
            prompt['fixed_other_roles']='Server retains other role formulas and mappings; propose changes to target_role only.'
        elif successor:
            if successor['body']['action']!='FACTOR_SEARCH':raise WorkflowConflict('Runtime successor action is invalid')
            prompt['authorized_runtime_feedback']=successor['body']['feedback']
            prompt['fixed_other_roles']='Server retains other role formulas; child mappings fit new training rows only. Propose target_role changes.'
        async with (await self.repository.pool()).acquire() as connection:
            async with connection.transaction():
                run=await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid for update',context['run_id'])
                if run['state']=='CANCELLED':return StageResult(disposition='WAIT',reason='WORKFLOW_CANCELLED')
                if await connection.fetchval('select exists(select 1 from workflow.model_calls where run_id=$1::uuid and generation=$2)',context['run_id'],context['generation']):
                    return StageResult(disposition='WAIT',reason='MODEL_ALREADY_QUEUED')
                budget=await budget_for(connection,context['run_id'],lock=True)
                if budget is None:return StageResult(disposition='WAIT',reason='MODEL_BUDGET_REQUIRED')
                from platforms.workflow_hub.application.campaign_budget import model_request_count
                count=await model_request_count(connection,budget['grant_id'])
                estimate=request_reservation(proposal_payload(prompt))
                reservation=estimate.amount
                if (count>=min(design['plan']['limits']['model_requests'],budget['max_model_requests']) or budget['provider_id']!=self.provider.provider_id
                        or budget['committed_cny']+budget['reserved_cny']+reservation>budget['authorized_cny']
                        or await billing_overrun(connection,budget['grant_id'])):
                    return StageResult(disposition='WAIT',reason='MODEL_BUDGET_EXHAUSTED')
                identifier=new_uuid7()
                await connection.execute('update workflow.model_grants set reserved_cny=reserved_cny+$2 where grant_id=$1',budget['grant_id'],reservation)
                await connection.execute('''insert into workflow.model_calls(call_id,run_id,grant_id,generation,provider_id,model,configuration_hash,
                    price_policy,prompt,prompt_hash,origin,state,reservation_cny) values($1::uuid,$2::uuid,$3,$4,$5,$6,$7,$8::jsonb,$9::jsonb,$10,$11,'QUEUED',$12)''',
                    identifier,context['run_id'],budget['grant_id'],context['generation'],self.provider.provider_id,self.provider.model,
                    self.provider.configuration_hash,json.dumps(estimate.policy),json.dumps(prompt),canonical_hash(prompt),self.provider.origin,reservation)
                dispatch=await self.repository.enqueue_in(connection,'model-proposal',context['run_id'],identifier,{'call_id':identifier})
                await connection.execute('update workflow.model_calls set dispatch_id=$2::uuid where call_id=$1::uuid',identifier,dispatch)
        return StageResult(disposition='WAIT',reason='MODEL_QUEUED')

    async def _claim(self, grant):
        repo=self.repository;identifier=grant['payload']['call_id']
        async with (await repo.pool()).acquire() as connection:
            async with connection.transaction():
                await repo.fence(connection,str(grant['dispatch_id']),str(grant['lease_token']))
                row=await connection.fetchrow('''select c.*,r.state as workflow_state,r.generation as workflow_generation,r.stage as workflow_stage from workflow.model_calls c
                    join workflow.runs r using(run_id) where call_id=$1::uuid for update of c,r''',identifier)
                if row is None or str(row['dispatch_id'])!=str(grant['dispatch_id']):raise WorkflowConflict('Unknown model task')
                if row['state']=='IN_FLIGHT':
                    await connection.execute("update workflow.model_calls set state='UNKNOWN',error_code='MODEL_RESULT_UNKNOWN' where call_id=$1::uuid",identifier)
                    return dict(row),False
                if row['state']!='QUEUED':return dict(row),False
                inherited=await budget_for(connection,str(row['run_id']))
                if inherited is None or inherited['grant_id']!=row['grant_id']:
                    raise WorkflowConflict('Model task differs from its campaign authority')
                if row['workflow_state']=='PAUSED':return None,False
                if (row['workflow_state'] in {'CANCELLED','COMPLETED','NO_QUALIFIED_CANDIDATE','FAILED','BUDGET_EXHAUSTED'}
                        or row['workflow_generation']!=row['generation'] or row['workflow_stage']!='FACTOR_SEARCH'):
                    await connection.execute("update workflow.model_calls set state='CANCELLED',error_code='WORKFLOW_NO_LONGER_ACCEPTS_CALL',completed_at=clock_timestamp() where call_id=$1::uuid",identifier)
                    await connection.execute('update workflow.model_grants set reserved_cny=reserved_cny-$2 where grant_id=$1',row['grant_id'],row['reservation_cny'])
                    return dict(row),False
                if self.provider.configuration_hash!=row['configuration_hash'] or self.provider.origin!=row['origin']:
                    raise WorkflowConflict('Model route changed after reservation')
                prompt=decoded(row['prompt'])
                estimate=request_reservation(proposal_payload(prompt))
                stored=decoded(row['price_policy'])
                if (canonical_hash(prompt)!=row['prompt_hash'] or estimate.amount>row['reservation_cny']
                        or ('reservation' in stored and stored!=estimate.policy)
                        or await billing_overrun(connection,row['grant_id'])):
                    raise WorkflowConflict('Model input or budget differs from reservation')
                delivery=await connection.fetchrow('select delivery,delivery_hash from workflow.data_requirements where run_id=$1',row['run_id'])
                design=await connection.fetchrow('select scope,holdout_bundle_hash from workflow.study_designs where run_id=$1',row['run_id'])
                if (delivery is None or canonical_hash(decoded(delivery['delivery']))!=delivery['delivery_hash']
                        or design is None or design['scope']!='SYNTHETIC_TECHNICAL' or design['holdout_bundle_hash'] is not None):
                    raise WorkflowConflict('Model input authority is no longer valid')
                proof=decoded(delivery['delivery'])
                try:
                    profile=await resolve_profile(connection,proof['provider_id'],'EQUITY')
                    require_data_use(proof['provider_id'],DataUse.FACTOR,profile=profile)
                except DataUseDeniedError:
                    await connection.execute("update workflow.model_calls set state='REJECTED',error_code='CURRENT_DATA_USE_DENIED',cost_upper_cny=0,completed_at=clock_timestamp() where call_id=$1::uuid",identifier)
                    await connection.execute('update workflow.model_grants set reserved_cny=reserved_cny-$2 where grant_id=$1',row['grant_id'],row['reservation_cny'])
                    return dict(row),False
                await connection.execute("update workflow.model_calls set state='IN_FLIGHT' where call_id=$1::uuid",identifier)
                return dict(row),True

    async def execute(self, grant):
        row,external=await self._claim(grant)
        if row is None:return False
        if not external:return await self._wake(row)
        repo=self.repository;identifier=grant['payload']['call_id']
        # The durable IN_FLIGHT marker commits before the only external request.
        metadata,response=None,None
        try:
            metadata,response=await self.provider.generate(decoded(row['prompt']))
            ProposalBatch.model_validate(response)
            state,error='SUCCEEDED',None
        except ModelHttpResponseError as failure:
            state,error='REJECTED','HTTP_'+str(failure.status)
        except Exception:
            state,error=('INVALID','MODEL_OUTPUT_INVALID') if metadata is not None else ('UNKNOWN','MODEL_RESULT_UNKNOWN')
        usage=metadata.get('usage') if metadata else None
        cost=usage_upper(usage)
        if cost is not None and cost>row['reservation_cny']:
            state,error,cost='UNKNOWN','MODEL_USAGE_OVER_RESERVATION',None
        elif metadata is not None and cost is None:
            state,error='UNKNOWN','MODEL_USAGE_NOT_EXPOSED'
        async with (await repo.pool()).acquire() as connection:
            async with connection.transaction():
                await repo.fence(connection,str(grant['dispatch_id']),str(grant['lease_token']))
                current=await connection.fetchrow('select state from workflow.model_calls where call_id=$1::uuid for update',identifier)
                if current['state']!='IN_FLIGHT':return True
                if cost is not None and cost<=row['reservation_cny']:
                    await connection.execute('''update workflow.model_grants set reserved_cny=reserved_cny-$2,committed_cny=committed_cny+$3 where grant_id=$1''',row['grant_id'],row['reservation_cny'],cost)
                else:cost=None  # Unknown billing keeps the whole reservation occupied.
                await connection.execute('''update workflow.model_calls set state=$2,error_code=$3,response=$4::jsonb,response_hash=$5,
                    usage=$6::jsonb,cost_upper_cny=$7,completed_at=clock_timestamp() where call_id=$1::uuid''',
                    identifier,state,error,json.dumps(response) if response is not None else None,
                    canonical_hash(response) if response is not None else None,json.dumps(usage) if usage is not None else None,cost)
        # A stage may still be finalizing its WAIT receipt. Redelivery of this finished
        # model task safely retries only this local wake-up, never the model request.
        return await self._wake(row)

    async def _wake(self, call):
        run=await self.repository.get_run(str(call['run_id']))
        if run and run['stage']=='FACTOR_SEARCH' and run['generation']==call['generation']:
            if run['state']=='WAITING':await self.repository.control(str(call['run_id']),'resume',expected_wait=(call['generation'],'FACTOR_SEARCH'))
            elif run['state']=='RUNNING':return False
        return True
