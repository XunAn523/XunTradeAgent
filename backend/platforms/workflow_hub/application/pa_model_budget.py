"""A and B share the original grant; each PA stage has one durable network admission."""
import json
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository,decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.domain.model_proposals import PA_MAX_REQUEST_BYTES,request_reservation,usage_upper
from platforms.workflow_hub.application.campaign_budget import billing_overrun,budget_for,activity_count,model_request_count
from platforms.workflow_hub.application.pa_plans import checked
from platforms.agent_trading_hub.adapters.llm.http_transport import decode_json_object


class PAModelBudget(DispatchRepository):
    def __init__(self,database_url,*,request_archive=None):
        super().__init__(database_url);self.request_archive=request_archive
    async def authorize(self,run_id,root_run_id,authority_key,provider_id):
        async with (await self.pool()).acquire() as c,c.transaction():
            return await self.authorize_in(c,run_id,root_run_id,authority_key,provider_id)

    @staticmethod
    async def authorize_in(c,run_id,root_run_id,authority_key,provider_id):
        budget=await budget_for(c,root_run_id,lock=True)
        if (budget is None or str(budget['run_id'])!=root_run_id or budget['authority_key']!=authority_key or budget['provider_id']!=provider_id):raise ValueError('PA_ORIGINAL_MODEL_AUTHORITY_REQUIRED')
        run=await c.fetchrow('select * from pa.runs where run_id=$1::uuid for update',run_id)
        if run is None:raise ValueError('PA_RUN_NOT_FOUND')
        proof=canonical_hash({'root_run_id':root_run_id,'run_id':run_id,'request_hash':run['request_hash'],'provider_id':provider_id})
        old=await c.fetchrow('select * from pa.model_authorizations where run_id=$1::uuid',run_id)
        if old:
            if old['grant_id']!=budget['grant_id'] or old['authority_hash']!=proof:raise ValueError('PA_MODEL_AUTHORITY_CANNOT_RESET')
            return str(old['grant_id'])
        count=await activity_count(c,budget['grant_id'])
        limit=budget['max_runs']
        if await c.fetchval("select to_regclass('pa.activity_extensions') is not null"):limit=await c.fetchval('select pa.activity_limit($1)',budget['grant_id'])
        if count>=limit:raise ValueError('PA_CAMPAIGN_ACTIVITY_LIMIT')
        await c.execute('''insert into pa.model_authorizations(run_id,grant_id,authority_hash,provider_id) values($1::uuid,$2,$3,$4)''',run_id,budget['grant_id'],proof,provider_id)
        if await c.fetchval("select to_regclass('pa.data_requests') is not null"):
            if await c.fetchval("select exists(select 1 from pa.data_requests where request_id=$1::uuid and state='ANALYZING')",run_id):
                await DispatchRepository.enqueue_in(c,'pa-workflow',run_id,run_id+':MODEL_AUTHORITY',{'request_id':run_id,'phase':'DIAGNOSIS'})
        return str(budget['grant_id'])

    async def complete(self,run_id,stage,grant,transport,payload,on_progress=None):
        if (stage not in {'DIAGNOSIS','DECISION'} or payload.get('model')!='deepseek-flash' or payload.get('max_tokens')!=2048
                or payload.get('thinking')!={'type':'disabled'} or len(json.dumps(payload,ensure_ascii=False).encode())>PA_MAX_REQUEST_BYTES):raise ValueError('PA_MODEL_REQUEST_POLICY')
        # Snapshot caller-owned dictionaries before the first await.
        payload=json.loads(json.dumps(payload,allow_nan=False))
        checksum=canonical_hash(payload);denied=False
        async with (await self.pool()).acquire() as c,c.transaction():
            authority=await c.fetchrow('''select g.*,p.max_model_requests from pa.model_authorizations a join workflow.model_grants g using(grant_id)
                join workflow.model_campaigns p using(grant_id) where a.run_id=$1::uuid for update of g''',run_id)
            if authority is None:raise ValueError('PA_MODEL_BUDGET_REQUIRED')
            await self.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            run=await c.fetchrow('select * from pa.runs where run_id=$1::uuid for update',run_id)
            if run['state']!='ANALYZING':raise ValueError('PA_MODEL_RUN_NOT_ACTIVE')
            binding=await c.fetchrow('select * from pa.account_bindings where account_id=$1',run['account_id'])
            if binding is None or binding['state']!='ACTIVE':raise ValueError('PA_ACCOUNT_PAUSED')
            from platforms.data_hub.application.data_policy import resolve_profile
            from platforms.data_hub.domain.data_use import DataUse,require_data_use
            profile=await resolve_profile(c,binding['provider_id'],'EQUITY')
            require_data_use(binding['provider_id'],DataUse.OBSERVE,profile=profile)
            previous=await c.fetchrow('select * from pa.model_calls where run_id=$1::uuid and stage=$2',run_id,stage)
            if previous:
                if previous['request_hash']!=checksum:raise ValueError('PA_MODEL_INPUT_CHANGED')
                if previous['state']=='SUCCEEDED':return {'usage':decoded(previous['usage'])},json.dumps(checked(previous,'response','response_hash'),ensure_ascii=False,separators=(',',':'))
                if previous['state']=='IN_FLIGHT':await c.execute("update pa.model_calls set state='UNKNOWN',error_code='PA_INTERRUPTED_UNKNOWN',completed_at=clock_timestamp() where call_id=$1",previous['call_id'])
                denied=True
            else:
                count=await model_request_count(c,authority['grant_id'])
                estimate=request_reservation(payload,max_bytes=PA_MAX_REQUEST_BYTES)
                reserve=estimate.amount
                if (count>=authority['max_model_requests']
                        or authority['committed_cny']+authority['reserved_cny']+reserve>authority['authorized_cny']
                        or await billing_overrun(c,authority['grant_id'])):
                    raise ValueError('PA_MODEL_BUDGET_EXHAUSTED')
                call_id=new_uuid7()
                origin=getattr(transport,'origin','LLM_API');artifact_id=None
                if origin=='LLM_API':
                    if self.request_archive is None:raise ValueError('PA_MODEL_REQUEST_ARCHIVE_REQUIRED')
                    artifact_id=await self.request_archive(call_id,payload,checksum)
                await c.execute('update workflow.model_grants set reserved_cny=reserved_cny+$2 where grant_id=$1',authority['grant_id'],reserve)
                if artifact_id is not None:
                    await c.execute('''insert into pa.model_calls(call_id,run_id,grant_id,stage,request_hash,origin,price_policy,state,reservation_cny,request_artifact_id)
                        values($1::uuid,$2::uuid,$3,$4,$5,$6,$7::jsonb,'IN_FLIGHT',$8,$9::uuid)''',call_id,run_id,authority['grant_id'],stage,checksum,
                        origin,json.dumps(estimate.policy),reserve,artifact_id)
                else:
                    await c.execute('''insert into pa.model_calls(call_id,run_id,grant_id,stage,request_hash,origin,price_policy,state,reservation_cny)
                        values($1::uuid,$2::uuid,$3,$4,$5,$6,$7::jsonb,'IN_FLIGHT',$8)''',call_id,run_id,authority['grant_id'],stage,checksum,origin,json.dumps(estimate.policy),reserve)
        if denied:raise ValueError('PA_MODEL_RESULT_UNKNOWN_NO_RETRY')
        metadata=content=None;response=None;state='UNKNOWN';code='PA_TRANSPORT_UNKNOWN';cost=None;accepted=False
        try:
            if canonical_hash(payload)!=checksum:raise ValueError('PA_MODEL_INPUT_CHANGED')
            metadata,content=await transport.complete(payload,on_progress)
            cost=usage_upper(metadata.get('usage'))
            try:response=decode_json_object(content);state='SUCCEEDED';code=None
            except ValueError:response={'rejected':'INVALID_JSON'};state='INVALID';code='PA_MODEL_INVALID_JSON'
            if cost is None:state='UNKNOWN';code='PA_USAGE_NOT_EXPOSED'
            elif cost>reserve:state='UNKNOWN';code='PA_USAGE_OVER_RESERVATION';cost=None
        except BaseException as error:
            from platforms.agent_trading_hub.adapters.llm.http_transport import ModelHttpResponseError
            if isinstance(error,ModelHttpResponseError):code='PA_HTTP_'+str(error.status)
            # The IN_FLIGHT marker remains durable even when the worker is killed.
            raise
        finally:
            if call_id:
                async with (await self.pool()).acquire() as c,c.transaction():
                    await c.fetchval('select grant_id from workflow.model_grants where grant_id=$1 for update',authority['grant_id'])
                    current=await c.fetchrow('select * from pa.model_calls where call_id=$1::uuid for update',call_id)
                    if current['state']=='IN_FLIGHT':
                        accepted=True
                        if cost is not None:
                            await c.execute('update workflow.model_grants set reserved_cny=reserved_cny-$2,committed_cny=committed_cny+$3 where grant_id=$1',authority['grant_id'],reserve,cost)
                        raw_usage=(metadata or {}).get('usage')
                        usage={k:v for k,v in (raw_usage if isinstance(raw_usage,dict) else {}).items() if k in {'prompt_tokens','completion_tokens','total_tokens'} and type(v) is int}
                        await c.execute('''update pa.model_calls set state=$2,cost_upper_cny=$3,response=$4::jsonb,response_hash=$5,usage=$6::jsonb,error_code=$7,
                            completed_at=clock_timestamp() where call_id=$1::uuid''',call_id,state,cost,json.dumps(response) if response is not None else None,
                            canonical_hash(response) if response is not None else None,json.dumps(usage),code)
        if not accepted:raise ValueError('PA_MODEL_RESULT_REQUIRES_RECONCILIATION')
        if state!='SUCCEEDED':raise ValueError(code)
        return {'usage':usage},json.dumps(response,ensure_ascii=False,separators=(',',':'))
