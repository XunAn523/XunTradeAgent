"""Reviewable management requests. HTTP never grants model money or qualification."""
from datetime import datetime,timedelta
from decimal import Decimal
import json
from uuid import UUID
from typing import Literal
from pydantic import Field,AwareDatetime
from platforms.factor_hub.domain.mining_contracts import Contract,canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.application.pa_plans import checked
from platforms.workflow_hub.application.pa_model_budget import PAModelBudget
from platforms.workflow_hub.application.pa_orders import PAOrders
from platforms.workflow_hub.domain.pa_plans import PAAutoPolicy

class LinkRequest(Contract):
    grant_id:UUID
    run_id:UUID
    reason:str=Field(min_length=3,max_length=500)
class ExtensionRequest(Contract):
    grant_id:UUID
    additional_activities:int=Field(ge=1,le=8,strict=True)
    base_revision:int=Field(ge=0,le=32,strict=True)
    reason:str=Field(min_length=3,max_length=500)
class PolicyRequest(Contract):
    grant_id:UUID
    account_id:UUID
    actions:tuple[Literal['ENTER_LONG','REDUCE_LONG','EXIT_LONG','CANCEL_ORDER'],...]=Field(min_length=1,max_length=4)
    maximum_notional:Decimal=Field(gt=0,le=100000,max_digits=24,decimal_places=2,allow_inf_nan=False)
    maximum_loss:Decimal=Field(gt=0,le=2000,max_digits=24,decimal_places=2,allow_inf_nan=False)
    maximum_plans:int=Field(ge=1,le=8,strict=True)
    valid_until:AwareDatetime
    reason:str=Field(min_length=3,max_length=500)

class PAManagement:
    def __init__(self,repo):self.repo=repo

    async def _grant(self,c,identifier,lock=False):
        row=await c.fetchrow('''select g.*,p.max_runs,p.max_model_requests,p.max_backtests from workflow.model_grants g
            join workflow.model_campaigns p using(grant_id) join workflow.runs r on r.run_id=g.run_id
            where g.grant_id=$1::uuid and r.tenant_id=$2::uuid'''+(' for update of g' if lock else ''),str(identifier),LOCAL_TENANT_ID)
        if row is None:raise ValueError('PA_MANAGEMENT_GRANT_NOT_OWNED')
        return row

    async def _principal(self,c,account=None):
        result=await c.fetchval('select principal_id from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid',str(account or '00000000-0000-0000-0000-000000000010'),LOCAL_TENANT_ID)
        if result is None:raise ValueError('PA_MANAGEMENT_OWNER_REQUIRED')
        return result

    async def _old(self,c,key,request):
        if not 8<=len(key)<=160:raise ValueError('PA_IDEMPOTENCY_KEY_REQUIRED')
        await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','pa-management:'+key)
        row=await c.fetchrow('select * from pa.management_commands where tenant_id=$1::uuid and idempotency_key=$2',LOCAL_TENANT_ID,key)
        if row:
            if row['request_hash']!=canonical_hash(request):raise ValueError('PA_MANAGEMENT_KEY_CONFLICT')
            return checked(row,'result','result_hash')

    async def _save(self,c,key,request,result):
        result=json.loads(json.dumps(result,default=str))
        await c.execute('insert into pa.management_commands(tenant_id,idempotency_key,request_hash,result,result_hash) values($1::uuid,$2,$3,$4::jsonb,$5)',
            LOCAL_TENANT_ID,key,canonical_hash(request),json.dumps(result),canonical_hash(result))
        return result

    async def create(self,kind,payload,key,model=None):
        request={'kind':kind,'payload':payload.model_dump(mode='json')}
        async with (await self.repo.pool()).acquire() as c,c.transaction():
            old=await self._old(c,key,request)
            if old:return old
            grant=await self._grant(c,payload.grant_id)
            body=request['payload'];principal=await self._principal(c)
            if kind=='LINK_MODEL':
                run=await c.fetchrow('select * from pa.runs where run_id=$1 and tenant_id=$2::uuid',payload.run_id,LOCAL_TENANT_ID)
                if run is None or run['state']!='ANALYZING':raise ValueError('PA_MODEL_LINK_REQUIRES_ANALYZING')
                if await c.fetchval("select exists(select 1 from pa.model_calls where run_id=$1 and state in ('UNKNOWN','IN_FLIGHT','INVALID'))",payload.run_id):raise ValueError('PA_UNKNOWN_MODEL_RESULT_NO_RETRY')
                if checked(run,'request','request_hash')['model']['provider_id']!=grant['provider_id']:raise ValueError('PA_MODEL_PROVIDER_DIFFERS')
                principal=await self._principal(c,run['account_id'])
            elif kind=='EXTEND_PA_ACTIVITIES':
                revision=await c.fetchval('select count(*) from pa.activity_extensions where grant_id=$1',grant['grant_id'])
                if revision!=payload.base_revision:raise ValueError('PA_EXTENSION_REVISION_CHANGED')
                if await c.fetchval('select pa.activity_limit($1)',grant['grant_id'])+payload.additional_activities>32:raise ValueError('PA_EXTENSION_HARD_LIMIT')
            elif kind=='AUTO_POLICY':
                binding=await c.fetchrow('select * from pa.account_bindings where account_id=$1 and tenant_id=$2::uuid',payload.account_id,LOCAL_TENANT_ID)
                if binding is None or binding['state']!='ACTIVE' or binding['provider_id']!='parquet_replay':raise ValueError('PA_AUTO_POLICY_ACCOUNT_SCOPE')
                now=await c.fetchval('select clock_timestamp()')
                if not now<payload.valid_until<=now+timedelta(days=7):raise ValueError('PA_AUTO_POLICY_EXPIRY_RANGE')
                if not model or model['provider_id']!=grant['provider_id']:raise ValueError('PA_MODEL_PROVIDER_DIFFERS')
                policy=PAAutoPolicy(account_id=payload.account_id,instrument_id=binding['instrument_id'],actions=payload.actions,
                    model_configuration_hash=model['configuration_hash'],prompt_version=model['prompt_version'],maximum_notional=payload.maximum_notional,
                    maximum_loss=payload.maximum_loss,maximum_plans=payload.maximum_plans,valid_until=payload.valid_until)
                body=body|{'policy':policy.model_dump(mode='json')};principal=await self._principal(c,payload.account_id)
            else:raise ValueError('PA_MANAGEMENT_KIND_INVALID')
            checksum=canonical_hash(body)
            await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','pa-proposal:'+kind+':'+checksum)
            row=await c.fetchrow('select request_id from pa.management_requests where tenant_id=$1::uuid and kind=$2 and payload_hash=$3',LOCAL_TENANT_ID,kind,checksum)
            if row is None:
                row=await c.fetchrow('''insert into pa.management_requests(request_id,tenant_id,principal_id,kind,grant_id,payload,payload_hash)
                    values($1::uuid,$2::uuid,$3,$4,$5,$6::jsonb,$7) returning request_id''',new_uuid7(),LOCAL_TENANT_ID,principal,kind,grant['grant_id'],json.dumps(body),checksum)
            return await self._save(c,key,request,{'request_id':str(row['request_id']),'kind':kind,'state':'PENDING_REVIEW'})

    async def review(self,request_id,decision,authority_key,reason,*,qualification=None,current_model=None):
        if decision not in {'APPROVED','REJECTED'} or not 3<=len(reason)<=500:raise ValueError('PA_MANAGEMENT_REVIEW_INVALID')
        async with (await self.repo.pool()).acquire() as c,c.transaction():
            proposal=await c.fetchrow('select * from pa.management_requests where request_id=$1::uuid and tenant_id=$2::uuid for update',request_id,LOCAL_TENANT_ID)
            if proposal is None:raise ValueError('PA_MANAGEMENT_REQUEST_NOT_FOUND')
            grant=await self._grant(c,proposal['grant_id'],lock=True)
            if grant['authority_key']!=authority_key:raise ValueError('PA_ORIGINAL_MODEL_AUTHORITY_REQUIRED')
            previous=await c.fetchrow('select * from pa.management_decisions where request_id=$1',proposal['request_id'])
            if previous:
                if previous['decision']!=decision:raise ValueError('PA_MANAGEMENT_ALREADY_REVIEWED')
                return checked(previous,'result','result_hash')
            body=checked(proposal,'payload','payload_hash');kind=proposal['kind'];result={'request_id':request_id,'decision':decision,'kind':kind,'reason':reason,'review_authority':'ORIGINAL_GRANT_OPERATOR'}
            if decision=='APPROVED' and kind=='EXTEND_PA_ACTIVITIES':
                revision=await c.fetchval('select count(*) from pa.activity_extensions where grant_id=$1',grant['grant_id'])
                if revision!=body['base_revision']:raise ValueError('PA_EXTENSION_REVISION_CHANGED')
                result|={'extension_id':new_uuid7(),'additional_activities':body['additional_activities'],'base_revision':revision}
            if decision=='APPROVED' and kind=='AUTO_POLICY':
                policy=PAAutoPolicy.model_validate(body['policy']);now=await c.fetchval('select clock_timestamp()')
                if (current_model is None or current_model['configuration_hash']!=policy.model_configuration_hash
                        or current_model['prompt_version']!=policy.prompt_version or current_model['provider_id']!=grant['provider_id']):raise ValueError('PA_MODEL_CONFIGURATION_CHANGED')
                if not now<policy.valid_until<=now+timedelta(days=7):raise ValueError('PA_AUTO_POLICY_EXPIRY_RANGE')
                self.validate_qualification(qualification,policy)
                active=await c.fetchval("select state='ACTIVE' from pa.account_bindings where account_id=$1",policy.account_id)
                if not active:raise ValueError('PA_ACCOUNT_PAUSED')
                result|={'policy_id':new_uuid7(),'policy_hash':canonical_hash(body['policy']),'qualification_hash':canonical_hash(qualification)}
            if decision=='APPROVED' and kind=='LINK_MODEL':
                run=await c.fetchrow('select state from pa.runs where run_id=$1::uuid and tenant_id=$2::uuid',body['run_id'],LOCAL_TENANT_ID)
                if run is None or run['state']!='ANALYZING':raise ValueError('PA_MODEL_LINK_REQUIRES_ANALYZING')
                if await c.fetchval("select exists(select 1 from pa.model_calls where run_id=$1::uuid and state in ('UNKNOWN','IN_FLIGHT','INVALID'))",body['run_id']):raise ValueError('PA_UNKNOWN_MODEL_RESULT_NO_RETRY')
                result|={'run_id':body['run_id'],'grant_id':str(grant['grant_id'])}
            await c.execute('insert into pa.management_decisions(request_id,decision,principal_id,result,result_hash) values($1,$2,$3,$4::jsonb,$5)',
                proposal['request_id'],decision,proposal['principal_id'],json.dumps(result),canonical_hash(result))
            if decision=='APPROVED' and kind=='EXTEND_PA_ACTIVITIES':
                await c.execute('''insert into pa.activity_extensions(extension_id,request_id,grant_id,base_revision,additional_activities)
                    values($1::uuid,$2,$3,$4,$5)''',result['extension_id'],proposal['request_id'],grant['grant_id'],result['base_revision'],body['additional_activities'])
            elif decision=='APPROVED' and kind=='LINK_MODEL':
                await PAModelBudget.authorize_in(c,body['run_id'],str(grant['run_id']),authority_key,grant['provider_id'])
            elif decision=='APPROVED' and kind=='AUTO_POLICY':
                await c.execute('''insert into pa.auto_policies(policy_id,account_id,body,policy_hash,qualification,qualification_hash,management_request_id)
                    values($1::uuid,$2::uuid,$3::jsonb,$4,$5::jsonb,$6,$7)''',result['policy_id'],str(policy.account_id),json.dumps(body['policy']),result['policy_hash'],json.dumps(qualification),result['qualification_hash'],proposal['request_id'])
                await self.schedule_policy_expiry(c,result['policy_id'],str(policy.account_id),policy.valid_until)
            return result

    @staticmethod
    def validate_qualification(proof,policy):
        if not isinstance(proof,dict):raise ValueError('PA_OPERATOR_QUALIFICATION_REQUIRED')
        if (proof.get('version')!='pa-auto-qualification-v1' or proof.get('scope')!='SYNTHETIC_PAPER_ONLY' or proof.get('passed') is not True
                or proof.get('live_qualified') is not False or proof.get('account_id')!=str(policy.account_id)
                or proof.get('model_configuration_hash')!=policy.model_configuration_hash or proof.get('prompt_version')!=policy.prompt_version):raise ValueError('PA_AUTO_QUALIFICATION_SCOPE')
        try:until=datetime.fromisoformat(proof['valid_until'])
        except (ValueError,KeyError,TypeError):raise ValueError('PA_AUTO_QUALIFICATION_EXPIRY') from None
        if until.tzinfo is None or until<policy.valid_until:raise ValueError('PA_AUTO_QUALIFICATION_EXPIRY')
        if not proof.get('artifacts') or not all(p.get('sha256') and p.get('tests',0)>0 and p.get('failed')==0 and p.get('skipped')==0 for p in proof['artifacts']):raise ValueError('PA_AUTO_QUALIFICATION_EVIDENCE')

    async def schedule_policy_expiry(self,c,policy_id,account,until):
        if await c.fetchval('select exists(select 1 from pa.policy_expiries where policy_id=$1::uuid)',policy_id):return
        dispatch=await self.repo.enqueue_in(c,'pa-workflow',account,'pa-policy-expiry:'+policy_id,{'phase':'POLICY_EXPIRY','policy_id':policy_id,'account_id':account})
        await c.execute('update core.dispatch_tasks set eligible_at=$2,next_delivery_at=$2 where dispatch_id=$1::uuid',dispatch,until)
        await c.execute('insert into pa.policy_expiries(policy_id,dispatch_id,expires_at) values($1::uuid,$2::uuid,$3)',policy_id,dispatch,until)

    async def register_policy_expiries(self,limit=100):
        if type(limit) is not int or not 1<=limit<=100:raise ValueError('PA_POLICY_EXPIRY_SCAN_LIMIT')
        async with (await self.repo.pool()).acquire() as c,c.transaction():
            rows=await c.fetch('''select p.* from pa.auto_policies p join pa.account_bindings b using(account_id)
                where b.tenant_id=$1::uuid and not exists(select 1 from pa.policy_expiries x where x.policy_id=p.policy_id)
                order by p.created_at limit $2 for update of p skip locked''',LOCAL_TENANT_ID,limit)
            for row in rows:
                body=PAAutoPolicy.model_validate(checked(row,'body','policy_hash'))
                await self.schedule_policy_expiry(c,str(row['policy_id']),str(row['account_id']),body.valid_until)
            return len(rows)

    async def revoke(self,policy_id,key,reason,*,lease=None):
        if not 3<=len(reason)<=500:raise ValueError('PA_POLICY_REVOCATION_REASON')
        request={'action':'REVOKE_POLICY','policy_id':policy_id,'reason':reason}
        async with (await self.repo.pool()).acquire() as c,c.transaction():
            if lease:
                await self.repo.fence(c,str(lease['dispatch_id']),str(lease['lease_token']))
                expiry=await c.fetchrow('select * from pa.policy_expiries where policy_id=$1::uuid',policy_id)
                if expiry is None or str(expiry['dispatch_id'])!=str(lease['dispatch_id']) or str(lease['aggregate_id'])!=str(lease['payload']['account_id']):raise ValueError('PA_POLICY_EXPIRY_SCOPE')
            old=await self._old(c,key,request)
            if old:return old
            policy=await c.fetchrow('''select p.* from pa.auto_policies p join pa.account_bindings b using(account_id)
                where p.policy_id=$1::uuid and b.tenant_id=$2::uuid for update of p''',policy_id,LOCAL_TENANT_ID)
            if policy is None:raise ValueError('PA_POLICY_NOT_OWNED')
            body=PAAutoPolicy.model_validate(checked(policy,'body','policy_hash'))
            if lease and (str(body.account_id)!=lease['payload']['account_id'] or body.valid_until>await c.fetchval('select clock_timestamp()')):raise ValueError('PA_POLICY_NOT_EXPIRED')
            await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','pa-policy:'+policy_id)
            await c.execute('insert into pa.policy_revocations(policy_id,reason) values($1::uuid,$2) on conflict do nothing',policy_id,reason)
            orders=await c.fetch('''select o.order_id,r.run_id from pa.approvals a join pa.runs r using(run_id)
                join trading.order_intents i on i.source_id=a.plan_id::text and i.account_id=r.account_id and i.source_type='AGENT'
                join trading.orders o using(order_intent_id) where a.policy_id=$1::uuid and o.status in ('ACCEPTED','PARTIALLY_FILLED') order by o.order_id''',policy_id)
            for order in orders:await PAOrders(self.repo).cancel_in(c,str(order['run_id']),str(order['order_id']),'RUN_CANCEL')
            return await self._save(c,key,request,{'policy_id':policy_id,'state':'REVOKED','ordinary_cancellations_dispatched':len(orders),'protective_exits_remain_managed':True})

    async def snapshot(self,run_id=None):
        async with (await self.repo.pool()).acquire() as c,c.transaction(isolation='repeatable_read',readonly=True):
            grants=await c.fetch('''select g.grant_id,g.run_id,g.provider_id,g.authorized_cny,g.committed_cny,g.reserved_cny,
                p.max_runs as base_activity_limit,p.max_model_requests,p.max_backtests,pa.activity_limit(g.grant_id) as activity_limit,
                (select count(*) from pa.activity_extensions where grant_id=g.grant_id) as revision,
                (select count(*) from workflow.campaign_members where grant_id=g.grant_id)+(select count(*) from pa.model_authorizations where grant_id=g.grant_id) as activities,
                (select count(*) from workflow.model_calls where grant_id=g.grant_id)+(select count(*) from pa.model_calls where grant_id=g.grant_id) as model_calls,
                (select count(*) from workflow.model_calls where grant_id=g.grant_id and state in ('UNKNOWN','IN_FLIGHT'))+(select count(*) from pa.model_calls where grant_id=g.grant_id and state in ('UNKNOWN','IN_FLIGHT')) as unresolved_calls
                from workflow.model_grants g join workflow.model_campaigns p using(grant_id) join workflow.runs r on r.run_id=g.run_id
                where r.tenant_id=$1::uuid order by g.created_at desc limit 20''',LOCAL_TENANT_ID)
            requests=await c.fetch('''select q.request_id,q.kind,q.grant_id,q.payload,q.payload_hash,q.created_at,d.decision,d.result,d.result_hash
                from pa.management_requests q left join pa.management_decisions d using(request_id) where q.tenant_id=$1::uuid order by q.created_at desc limit 30''',LOCAL_TENANT_ID)
            policies=await c.fetch('''select p.policy_id,p.account_id,p.body,p.policy_hash,p.qualification_hash,x.reason as revoked_reason,
                (select count(*) from pa.approvals a where a.policy_id=p.policy_id) as used
                from pa.auto_policies p join pa.account_bindings b using(account_id) left join pa.policy_revocations x using(policy_id)
                where b.tenant_id=$1::uuid order by p.created_at desc limit 100''',LOCAL_TENANT_ID)
            now=await c.fetchval('select clock_timestamp()');authorization=None
            if run_id:
                authorization=await c.fetchrow('''select a.grant_id,r.state,r.reason from pa.runs r left join pa.model_authorizations a using(run_id)
                    where r.run_id=$1::uuid and r.tenant_id=$2::uuid''',run_id,LOCAL_TENANT_ID)
            qualified=[]
            for row in policies:
                body=checked(row,'body','policy_hash');expired=datetime.fromisoformat(body['valid_until'])<=now
                state='REVOKED' if row['revoked_reason'] else 'EXPIRED' if expired else 'EXHAUSTED' if row['used']>=body['maximum_plans'] else 'ACTIVE'
                qualified.append(dict(row)|{'body':body,'state':state,'can_revoke':row['revoked_reason'] is None})
            return {'observed_at':now,'budgets':[dict(g)|{'remaining_cny':g['authorized_cny']-g['committed_cny']-g['reserved_cny']} for g in grants],
                'requests':[dict(r)|{'payload':checked(r,'payload','payload_hash'),'result':checked(r,'result','result_hash') if r['result'] is not None else None,'state':r['decision'] or 'PENDING_REVIEW'} for r in requests],
                'policies':qualified,'authorization':dict(authorization) if authorization else None,'review_authority':'LOCAL_OPERATOR_ONLY','billing_status':'UPPER_BOUND_NOT_PROVIDER_INVOICE'}
