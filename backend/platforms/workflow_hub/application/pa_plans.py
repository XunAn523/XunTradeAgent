"""Append-only PA plan revisions and approvals; this module never sends an order."""
import json
from decimal import Decimal
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository,decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.domain.pa_plans import PAPlan,PAAutoPolicy,check_plan


def checked(row,field,checksum):
    value=decoded(row[field])
    if canonical_hash(value)!=row[checksum]:raise ValueError('PA_EVIDENCE_INTEGRITY')
    return value


class PAPlans(DispatchRepository):
    async def get(self,run_id):
        row=await (await self.pool()).fetchrow('select * from pa.runs where tenant_id=$1::uuid and run_id=$2::uuid',LOCAL_TENANT_ID,run_id)
        if row is None:return None
        return dict(row)|{'request':checked(row,'request','request_hash'),'account_context':checked(row,'account_context','account_context_hash')}

    async def _run(self,c,run_id):
        row=await c.fetchrow('select * from pa.runs where tenant_id=$1::uuid and run_id=$2::uuid for update',LOCAL_TENANT_ID,run_id)
        if row is None:raise ValueError('PA_RUN_NOT_FOUND')
        checked(row,'request','request_hash');checked(row,'account_context','account_context_hash')
        return row

    async def _plan(self,c,plan_id):
        row=await c.fetchrow('select * from pa.plan_versions where plan_id=$1::uuid',plan_id)
        if row is None:raise ValueError('PA_PLAN_NOT_FOUND')
        return row,PAPlan.model_validate(checked(row,'body','plan_hash'))

    async def install(self,run_id,plan:PAPlan,analysis_evidence_hash,*,lease=None):
        async with (await self.pool()).acquire() as c,c.transaction():
            if lease:await self.fence(c,str(lease['dispatch_id']),str(lease['lease_token']))
            run=await self._run(c,run_id)
            if run['current_plan_id']:
                row,_=await self._plan(c,run['current_plan_id'])
                if row['revision'] or row['plan_hash']!=plan.identity() or row['analysis_evidence_hash']!=analysis_evidence_hash:raise ValueError('PA_ORIGINAL_PLAN_CONFLICT')
                return dict(row)
            if run['state'] not in {'QUEUED','ANALYZING'}:raise ValueError('PA_RUN_NOT_ANALYZING')
            self.scope(run,plan)
            check_plan(plan,decoded(run['account_context']),await c.fetchval('select clock_timestamp()'))
            identifier=new_uuid7();body=plan.model_dump(mode='json')
            row=await c.fetchrow('''insert into pa.plan_versions(plan_id,run_id,revision,origin,body,plan_hash,analysis_evidence_hash)
                values($1::uuid,$2::uuid,0,'PA_ORIGINAL',$3::jsonb,$4,$5) returning *''',identifier,run_id,json.dumps(body),plan.identity(),analysis_evidence_hash)
            await c.execute('''update pa.runs set current_plan_id=$2::uuid,state=$3,reason=$4,updated_at=clock_timestamp() where run_id=$1::uuid''',
                run_id,identifier,'STOPPED' if plan.action=='NO_TRADE' else 'WAITING_APPROVAL','PA_NO_TRADE' if plan.action=='NO_TRADE' else 'PA_CONFIRMATION_REQUIRED')
            if plan.action=='NO_TRADE':
                await self.enqueue_in(c,'pa-workflow',run_id,'pa-reconcile-plan:'+identifier,{'request_id':run_id,'phase':'RECONCILIATION','cause_key':'plan:'+identifier})
            else:
                from platforms.workflow_hub.application.pa_orders import schedule_expiry
                await schedule_expiry(c,self,identifier,run_id,plan.valid_until)
            return dict(row)

    @staticmethod
    def scope(run,plan):
        if (str(plan.account_id)!=str(run['account_id']) or str(plan.snapshot_id)!=str(run['snapshot_id'])
                or plan.snapshot_hash!=run['snapshot_hash'] or plan.account_context_hash!=run['account_context_hash']):raise ValueError('PA_PLAN_INPUT_SCOPE')

    async def edit(self,run_id,plan:PAPlan,key):
        request={'action':'HUMAN_EDIT','plan':plan.model_dump(mode='json')}
        async with (await self.pool()).acquire() as c,c.transaction():
            run=await self._run(c,run_id)
            old=await self._command(c,run_id,key,request)
            if old:return old
            if run['state']!='WAITING_APPROVAL':raise ValueError('PA_EDIT_REQUIRES_UNSUBMITTED_PLAN')
            current,original=await self._plan(c,run['current_plan_id']);self.scope(run,plan)
            if (plan.action!=original.action or plan.reference_price!=original.reference_price or plan.valid_until>original.valid_until
                    or plan.quantity>original.quantity or current['revision']>=8):raise ValueError('PA_EDIT_EXPANDS_OR_CHANGES_INTENT')
            context=decoded(run['account_context']);check_plan(plan,context,await c.fetchval('select clock_timestamp()'))
            if plan.action=='ENTER_LONG':
                before=original.limit_price or original.reference_price;after=plan.limit_price or plan.reference_price
                if plan.quantity*after>original.quantity*before or plan.quantity*(after-plan.stop_loss_price)>original.quantity*(before-original.stop_loss_price):raise ValueError('PA_EDIT_EXPANDS_RISK')
            identifier=new_uuid7()
            await c.execute('''insert into pa.plan_versions(plan_id,run_id,revision,parent_plan_id,origin,body,plan_hash,analysis_evidence_hash)
                values($1::uuid,$2::uuid,$3,$4,'HUMAN_EDIT',$5::jsonb,$6,$7)''',identifier,run_id,current['revision']+1,current['plan_id'],json.dumps(plan.model_dump(mode='json')),plan.identity(),current['analysis_evidence_hash'])
            await c.execute('update pa.runs set current_plan_id=$2::uuid,updated_at=clock_timestamp() where run_id=$1::uuid',run_id,identifier)
            from platforms.workflow_hub.application.pa_orders import schedule_expiry
            await schedule_expiry(c,self,identifier,run_id,plan.valid_until)
            return await self._save_command(c,run_id,key,request,{'plan_id':identifier,'plan_hash':plan.identity(),'revision':current['revision']+1})

    async def approve(self,run_id,plan_hash,key,*,policy_id=None):
        request={'action':'APPROVE','plan_hash':plan_hash,'policy_id':str(policy_id) if policy_id else None}
        async with (await self.pool()).acquire() as c,c.transaction():
            # Serialize quota first; execution uses source/binding before run/account.
            policy=await c.fetchrow('select * from pa.auto_policies where policy_id=$1::uuid for update',policy_id) if policy_id else None
            run=await self._run(c,run_id)
            old=await self._command(c,run_id,key,request)
            if old:return old
            if run['state'] not in {'WAITING_APPROVAL','APPROVED','EXECUTING','OBSERVING'}:raise ValueError('PA_PLAN_NOT_APPROVABLE')
            row,plan=await self._plan(c,run['current_plan_id'])
            if row['plan_hash']!=plan_hash:raise ValueError('PA_CONFIRMATION_HASH_CHANGED')
            previous=await c.fetchrow('select * from pa.approvals where plan_id=$1',row['plan_id'])
            if previous:return await self._save_command(c,run_id,key,request,dict(previous))
            context=decoded(run['account_context']);now=await c.fetchval('select clock_timestamp()')
            check_plan(plan,context,now)
            if plan.action=='NO_TRADE':raise ValueError('PA_NO_TRADE_CANNOT_APPROVE')
            binding=await c.fetchrow('select state from pa.account_bindings where account_id=$1',run['account_id'])
            if binding is None or binding['state']!='ACTIVE':raise ValueError('PA_ACCOUNT_PAUSED')
            if policy_id:
                if policy is None or policy['account_id']!=run['account_id'] or await c.fetchval('select exists(select 1 from pa.policy_revocations where policy_id=$1)',policy['policy_id']):raise ValueError('PA_AUTO_POLICY_UNAVAILABLE')
                body=PAAutoPolicy.model_validate(checked(policy,'body','policy_hash'));proof=checked(policy,'qualification','qualification_hash')
                if (proof.get('scope')!='SYNTHETIC_PAPER_ONLY' or proof.get('passed') is not True or proof.get('live_qualified') is not False
                        or body.valid_until<=now or body.instrument_id!=plan.instrument_id or body.model_configuration_hash!=run['model_configuration_hash']
                        or body.prompt_version!=run['prompt_version'] or plan.action not in body.actions or row['origin']!='PA_ORIGINAL'):
                    raise ValueError('PA_AUTO_POLICY_SCOPE_OR_QUALIFICATION')
                used=await c.fetchval('select count(*) from pa.approvals where policy_id=$1',policy['policy_id'])
                if used>=body.maximum_plans:raise ValueError('PA_AUTO_POLICY_QUOTA')
                check_plan(plan,context,now,maximum_notional=body.maximum_notional,maximum_loss=body.maximum_loss)
            principal=await c.fetchval('select principal_id from trading.accounts where account_id=$1 and tenant_id=$2::uuid',run['account_id'],LOCAL_TENANT_ID)
            if principal is None:raise ValueError('PA_ACCOUNT_OWNER_REQUIRED')
            result=await c.fetchrow('''insert into pa.approvals(approval_id,run_id,plan_id,plan_hash,mode,principal_id,policy_id)
                values($1::uuid,$2::uuid,$3,$4,$5,$6,$7::uuid) returning *''',new_uuid7(),run_id,row['plan_id'],plan_hash,
                'AUTO' if policy_id else 'HUMAN_CONFIRMED',None if policy_id else principal,policy_id)
            await self.enqueue_in(c,'pa-workflow',run_id,str(row['plan_id'])+':EXECUTION',{'request_id':run_id,'phase':'EXECUTION','plan_id':str(row['plan_id'])})
            await c.execute("update pa.runs set state='APPROVED',reason='PA_EXECUTION_QUEUED',updated_at=clock_timestamp() where run_id=$1::uuid",run_id)
            return await self._save_command(c,run_id,key,request,dict(result))

    async def _command(self,c,run_id,key,request):
        if not 8<=len(key)<=160:raise ValueError('PA_IDEMPOTENCY_KEY_REQUIRED')
        row=await c.fetchrow('select * from pa.commands where run_id=$1::uuid and idempotency_key=$2',run_id,key)
        if row is None:return None
        if row['request_hash']!=canonical_hash(request):raise ValueError('PA_COMMAND_KEY_CONFLICT')
        return checked(row,'result','result_hash')

    async def _save_command(self,c,run_id,key,request,result):
        # JSON wire identity makes first and repeated responses exactly equal.
        result=json.loads(json.dumps(result,default=str))
        await c.execute('''insert into pa.commands(run_id,idempotency_key,request_hash,result,result_hash)
            values($1::uuid,$2,$3,$4::jsonb,$5)''',run_id,key,canonical_hash(request),json.dumps(result),canonical_hash(result))
        return result
