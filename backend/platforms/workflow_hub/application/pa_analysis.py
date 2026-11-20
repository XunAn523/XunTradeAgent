"""Kafka stages over frozen D0/account context; model output remains an unapproved plan."""
import json
from datetime import datetime
from decimal import Decimal,ROUND_DOWN,ROUND_UP
from uuid import uuid5,NAMESPACE_URL
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.agent_trading_hub.application.analysis_validation import validate_diagnosis,validate_decision
from platforms.agent_trading_hub.ports.analysis_engine import IncrementalAnalysisContext
from platforms.shared.adapters.analytics import AnalyticsStore
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.workflow_hub.domain.pa_plans import PAPlan
from platforms.workflow_hub.application.pa_inputs import account_context
from platforms.workflow_hub.application.pa_plans import checked
from platforms.workflow_hub.application.pa_model_budget import PAModelBudget


class PAAnalysis:
    def __init__(self,inputs,provider):
        self.inputs,self.provider=inputs,provider
        self.analytics=AnalyticsStore(inputs.database_url)
        self.budget=PAModelBudget(inputs.database_url,request_archive=self.archive_request)

    async def close(self):await self.analytics.close();await self.budget.close()

    async def archive_request(self,call_id,payload,checksum):
        raw=json.dumps(payload,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
        artifact=await self.analytics.files.put_immutable(raw,tenant_id=LOCAL_TENANT_ID,artifact_id=call_id,
            kind='pa.model-request',content_type='application/json',retention_class='research-audit')
        artifact=await self.analytics.artifacts.register(artifact,metadata={'call_id':call_id,'request_hash':checksum})
        if artifact.sha256!=checksum:raise ValueError('PA_MODEL_REQUEST_ARCHIVE_HASH')
        return str(artifact.artifact_id)

    async def result(self,run_id,stage):
        row=await (await self.inputs.pool()).fetchrow('''select r.*,p.state as projection_state from pa.stage_results r
            join core.analytics_projections p using(projection_id) where run_id=$1::uuid and stage=$2''',run_id,stage)
        if row is None:return None
        return dict(row)|{'metadata':checked(row,'metadata','metadata_hash')}

    async def save(self,run,stage,payload,grant):
        old=await self.result(str(run['run_id']),stage)
        metadata={'version':'pa-analysis-stage-v1','run_id':str(run['run_id']),'stage':stage,'payload':payload,'origin':run['request']['model']['origin'],
            'snapshot_hash':run['snapshot_hash'],'account_context_hash':run['account_context_hash'],'model_configuration_hash':run['model_configuration_hash'],
            'prompt_version':run['prompt_version'],'data_label':'模拟数据 · 自有合成行情','live_qualified':False,'real_alpha_qualified':False}
        if old:
            if old['metadata']!=metadata:raise ValueError('PA_ANALYSIS_RESULT_CHANGED')
            return old
        identifier=str(uuid5(NAMESPACE_URL,'pa-stage:'+str(run['run_id'])+':'+stage))
        point={'observed_at':run['created_at'].isoformat(),'stage':stage,'snapshot_hash':run['snapshot_hash'],'payload_hash':canonical_hash(payload)}
        body=metadata|{'series':{'stages':[point]}}
        projection=await self.analytics.observe('pa-analysis',identifier,body)
        async with (await self.inputs.pool()).acquire() as c,c.transaction():
            await self.inputs.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            current=await self.inputs._run(c,str(run['run_id']))
            if current['state']!='ANALYZING':raise ValueError('PA_RUN_NOT_ANALYZING')
            await c.execute('''insert into pa.stage_results(result_id,run_id,stage,metadata,metadata_hash,result_hash,projection_id)
                values($1::uuid,$2::uuid,$3,$4::jsonb,$5,$6,$7::uuid) on conflict(run_id,stage) do nothing''',identifier,str(run['run_id']),stage,
                json.dumps(metadata),canonical_hash(metadata),canonical_hash(body),projection)
        return await self.result(str(run['run_id']),stage)

    async def execute(self,grant):
        identifier=grant['payload']['request_id'];phase=grant['payload']['phase'];repo=self.inputs
        if str(grant['aggregate_id'])!=identifier:raise ValueError('PA_DISPATCH_SCOPE')
        run=await repo.get(identifier)
        if run is None:return True
        if run['state']=='WAITING_APPROVAL' and run['request'].get('approval_mode')=='AUTO':
            await self.auto_approve(run);return True
        if run['state']!='ANALYZING':return True
        if phase not in {'DIAGNOSIS','DECISION'}:raise ValueError('PA_ANALYSIS_PHASE')
        model=run['request']['model']
        if self.provider.metadata()!=model:raise ValueError('PA_MODEL_CONFIGURATION_CHANGED')
        async with (await repo.pool()).acquire() as c,c.transaction():
            await repo.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            current=await account_context(c,str(run['account_id']),run['request']['instrument_id'])
            if canonical_hash(current)!=run['account_context_hash']:raise ValueError('PA_ACCOUNT_CHANGED_REANALYZE')
        saved=await self.result(identifier,phase)
        if saved is None:
            _,snapshot=await repo.analysis_snapshot(identifier)
            if model['origin']=='LLM_API' and not await (await repo.pool()).fetchval('select exists(select 1 from pa.model_authorizations where run_id=$1::uuid)',identifier):
                raise ValueError('PA_MODEL_BUDGET_REQUIRED')
            context=IncrementalAnalysisContext(account_context=run['account_context'])
            engine=self.provider.engine()
            if model['origin']=='LLM_API':
                transport=engine._http;budget=self.budget
                class BoundedTransport:
                    async def complete(self,payload,progress):return await budget.complete(identifier,phase,grant,transport,payload,progress)
                engine._http=BoundedTransport()
            if phase=='DIAGNOSIS':
                outcome=await engine.diagnose(snapshot,run['request']['objective'],context)
                validate_diagnosis(snapshot,outcome.payload)
            else:
                previous=await self.result(identifier,'DIAGNOSIS')
                if previous is None or previous['projection_state']!='READY':return False
                outcome=await engine.decide(snapshot,run['request']['objective'],previous['metadata']['payload'],context)
                validate_decision(snapshot,previous['metadata']['payload'],outcome.payload,account_context=run['account_context'])
            saved=await self.save(run,phase,outcome.payload,grant)
        if saved['projection_state']!='READY':return False
        points=await self.analytics.read_points(str(saved['projection_id']),'stages',0,1)
        if canonical_hash(saved['metadata']|{'series':{'stages':points}})!=saved['result_hash']:raise ValueError('PA_ANALYSIS_CH_IDENTITY')
        if phase=='DIAGNOSIS':
            async with (await repo.pool()).acquire() as c,c.transaction():
                await repo.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
                await repo.enqueue_in(c,'pa-workflow',identifier,identifier+':DECISION',{'request_id':identifier,'phase':'DECISION'})
            return True
        plan=await self.compile_plan(run,saved['metadata']['payload'])
        await repo.install(identifier,plan,saved['result_hash'],lease=grant)
        if run['request'].get('approval_mode')=='AUTO' and plan.action!='NO_TRADE':await self.auto_approve(await repo.get(identifier))
        return True

    async def auto_approve(self,run):
        row,plan=await self.inputs._plan(await self.inputs.pool(),run['current_plan_id'])
        await self.inputs.approve(str(run['run_id']),plan.identity(),'automatic:'+str(row['plan_id']),policy_id=run['request']['policy_id'])

    async def compile_plan(self,run,payload):
        _,snapshot=await self.inputs.analysis_snapshot(str(run['run_id']));ctx=run['account_context']
        action=payload['trade_action'];quantity=Decimal(run['request']['quantity'])
        if action in {'NO_TRADE','CANCEL_ORDER'}:quantity=Decimal(0)
        elif action=='EXIT_LONG':quantity=Decimal(ctx['quantity'])
        elif action=='REDUCE_LONG':quantity=min(quantity,Decimal(ctx['quantity'])-Decimal(100))
        def tick(value,rounding=ROUND_DOWN):return Decimal(str(value)).quantize(Decimal('.01'),rounding=rounding) if value is not None else None
        async with (await self.inputs.pool()).acquire() as c:
            until=await c.fetchval('''select min(d.close_at) from market.instrument_trading_specs s join market.market_calendar_sessions d
                on d.calendar_id=s.market_calendar_id and d.calendar_version=s.market_calendar_version
                where s.instrument_id=$1 and s.effective_from<=clock_timestamp() and (s.effective_to is null or s.effective_to>clock_timestamp())
                and d.is_trading_day and d.open_at>clock_timestamp()''',snapshot.instrument_id)
        if until is None:raise ValueError('PA_FUTURE_SESSION_CALENDAR_REQUIRED')
        if payload.get('expires_at'):
            declared=datetime.fromisoformat(payload['expires_at'])
            if declared.tzinfo is None:raise ValueError('PA_AWARE_EXPIRY_REQUIRED')
            until=min(until,declared)
        targets=payload.get('take_profits') or []
        return PAPlan.model_validate({'account_id':str(run['account_id']),'instrument_id':snapshot.instrument_id,'snapshot_id':snapshot.snapshot_id,
            'snapshot_hash':snapshot.snapshot_hash,'account_context_hash':run['account_context_hash'],'action':action,'quantity':str(quantity),
            'reference_price':str(snapshot.closed_bars[-1].close),'order_type':payload['order_kind'] if action not in {'NO_TRADE','CANCEL_ORDER'} else 'MARKET',
            'limit_price':tick(payload.get('entry_price')) if payload['order_kind']=='LIMIT' and action not in {'NO_TRADE','CANCEL_ORDER'} else None,
            'stop_loss_price':tick(payload.get('stop_loss_price'),ROUND_UP) if action=='ENTER_LONG' else None,
            'take_profit_price':tick(targets[0]) if targets and action=='ENTER_LONG' else None,
            'cancel_order_id':payload.get('cancel_order_id') if action=='CANCEL_ORDER' else None,'valid_until':until})
