"""Workflow B consumes the shared D0 range service, never the Agent builtin fixture."""
from datetime import datetime
import json
from typing import Literal
from uuid import UUID
from pydantic import Field,model_validator
from platforms.factor_hub.domain.mining_contracts import Contract,canonical_hash
from platforms.data_hub.domain.data_use import DataUse
from platforms.data_hub.domain.range_delivery import RangeRequest
from platforms.data_hub.application.assess_frozen_input import assess_frozen_input
from platforms.data_hub.application.seeded_history import canonical_bar_from_row
from platforms.data_hub.adapters.repositories.postgres.range_delivery_repository import RangeDeliveryRepository
from platforms.agent_trading_hub.domain.models import AnalysisSnapshot,AnalysisSourceProfile,AnalysisMode,Replayability,RunMode
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.application.pa_plans import PAPlans,checked


class PAStart(Contract):
    account_id:UUID
    instrument_id:str=Field(pattern=r'^EQUITY:CN\.SSE:(600|601|603|605)[0-9]{3}$')
    objective:str=Field(min_length=3,max_length=500)
    quantity:int=Field(default=100,ge=100,le=10000,strict=True)
    approval_mode:Literal['HUMAN_CONFIRMED','AUTO']='HUMAN_CONFIRMED'
    policy_id:UUID|None=None

    @model_validator(mode='after')
    def ordinary_lot(self):
        if self.quantity%100:raise ValueError('PA_REQUEST_LOT_REQUIRED')
        return self


def wire(value):return json.loads(json.dumps(value,default=str))


async def account_context(c,account_id,instrument_id,*,lock=True):
    account=await c.fetchrow("""select a.state,b.available_cash,b.reserved_cash from trading.accounts a join trading.account_balances b using(account_id)
        where a.account_id=$1::uuid and a.tenant_id=$2::uuid and b.currency='CNY'"""+(' for update of a,b' if lock else ''),account_id,LOCAL_TENANT_ID)
    if account is None or account['state']!='ACTIVE':raise ValueError('PA_ACCOUNT_NOT_ACTIVE')
    position=await c.fetchrow('select net_quantity,average_open_price,realized_pnl from trading.positions where account_id=$1::uuid and instrument_id=$2',account_id,instrument_id)
    pending=await c.fetch('''select o.order_id,o.status,i.instrument_id,i.quantity,coalesce(p.filled_quantity,0) as filled_quantity,i.request_hash from trading.orders o join trading.order_intents i using(order_intent_id)
        left join trading.paper_order_progress p using(order_id)
        where i.account_id=$1::uuid and o.status in ('ACCEPTED','PARTIALLY_FILLED') order by o.order_id limit 101''',account_id)
    protection=await c.fetch('''select protective_exit_id,state,remaining_quantity,stop_loss_price,take_profit_price from trading.protective_exit_rules
        where account_id=$1::uuid and instrument_id=$2
        and not (state in ('CANCELLED','TRIGGERED') and remaining_quantity=0)
        order by protective_exit_id limit 101''',account_id,instrument_id)
    audit=await c.fetchrow("select count(*) as entries,coalesce(sum(amount),0) as cash from trading.cash_ledger_entries where account_id=$1::uuid and currency='CNY'",account_id)
    if len(pending)>100 or len(protection)>100 or audit['cash']!=account['available_cash']:raise ValueError('PA_ACCOUNT_RECONCILIATION_REQUIRED')
    return wire({'version':'pa-account-context-v1','account_id':str(account_id),'instrument_id':instrument_id,
        'available_cash':str(account['available_cash']),'reserved_cash':str(account['reserved_cash']),
        'quantity':str(position['net_quantity']) if position else '0','position':dict(position) if position else None,
        'pending_orders':[dict(row) for row in pending],'protection':[dict(row) for row in protection],
        'cash_ledger_entries':audit['entries'],'data_label':'模拟数据 · 自有合成行情'})


class PAInputs(PAPlans):
    def __init__(self,database_url,snapshots):
        super().__init__(database_url);self.snapshots=snapshots;self.ranges=RangeDeliveryRepository(database_url)

    async def close(self):await self.ranges.close();await super().close()

    async def create_request(self,request:PAStart,key,model):
        if not 8<=len(key)<=160:raise ValueError('PA_IDEMPOTENCY_KEY_REQUIRED')
        if (request.approval_mode=='AUTO')!=(request.policy_id is not None):raise ValueError('PA_AUTO_POLICY_REFERENCE_REQUIRED')
        body=request.model_dump(mode='json')|{'model':model};checksum=canonical_hash(body)
        async with (await self.pool()).acquire() as c,c.transaction():
            await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','pa-request:'+key)
            old=await c.fetchrow('select * from pa.data_requests where tenant_id=$1::uuid and idempotency_key=$2',LOCAL_TENANT_ID,key)
            if old:
                if old['request_hash']!=checksum:raise ValueError('PA_REQUEST_KEY_CONFLICT')
                return dict(old)
            binding=await c.fetchrow('select * from pa.account_bindings where account_id=$1::uuid and tenant_id=$2::uuid',str(request.account_id),LOCAL_TENANT_ID)
            if binding is None or binding['state']!='ACTIVE' or binding['instrument_id']!=request.instrument_id or binding['provider_id']!='parquet_replay':raise ValueError('PA_EXPLICIT_ACCOUNT_SCOPE_REQUIRED')
            if request.policy_id:
                from platforms.workflow_hub.domain.pa_plans import PAAutoPolicy
                policy=await c.fetchrow('select * from pa.auto_policies where policy_id=$1 and account_id=$2::uuid',request.policy_id,str(request.account_id))
                if policy is None:raise ValueError('PA_AUTO_POLICY_UNAVAILABLE')
                scope=PAAutoPolicy.model_validate(checked(policy,'body','policy_hash'));proof=checked(policy,'qualification','qualification_hash')
                if (await c.fetchval('select exists(select 1 from pa.policy_revocations where policy_id=$1)',request.policy_id)
                        or scope.valid_until<=await c.fetchval('select clock_timestamp()') or scope.instrument_id!=request.instrument_id
                        or scope.model_configuration_hash!=model['configuration_hash'] or scope.prompt_version!=model['prompt_version']
                        or proof.get('scope')!='SYNTHETIC_PAPER_ONLY' or proof.get('passed') is not True or proof.get('live_qualified') is not False):raise ValueError('PA_AUTO_POLICY_SCOPE_OR_QUALIFICATION')
                if await c.fetchval('select count(*) from pa.approvals where policy_id=$1',request.policy_id)>=scope.maximum_plans:raise ValueError('PA_AUTO_POLICY_QUOTA')
            identifier=new_uuid7()
            await c.execute('''insert into pa.data_requests(request_id,tenant_id,idempotency_key,request,request_hash,account_id,state)
                values($1::uuid,$2::uuid,$3,$4::jsonb,$5,$6::uuid,'QUEUED')''',identifier,LOCAL_TENANT_ID,key,json.dumps(body),checksum,str(request.account_id))
            dispatch=await self.enqueue_in(c,'pa-workflow',identifier,identifier+':DATA',{'request_id':identifier,'phase':'DATA'})
            await c.execute('update pa.data_requests set dispatch_id=$2::uuid where request_id=$1::uuid',identifier,dispatch)
            return dict(await c.fetchrow('select * from pa.data_requests where request_id=$1::uuid',identifier))

    async def data(self,grant):
        identifier=grant['payload']['request_id']
        if str(grant['aggregate_id'])!=identifier:raise ValueError('PA_DISPATCH_PARENT_SCOPE')
        async with (await self.pool()).acquire() as c,c.transaction():
            await self.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            request=await c.fetchrow('select * from pa.data_requests where request_id=$1::uuid and tenant_id=$2::uuid for update',identifier,LOCAL_TENANT_ID)
            if request is None or request['state'] not in {'QUEUED','WAITING_DATA'}:return True
            body=checked(request,'request','request_hash')
            if str(request['dispatch_id'])!=str(grant['dispatch_id']):
                delivery_id=grant['payload'].get('delivery_id')
                if not delivery_id or not await c.fetchval('select exists(select 1 from pa.range_consumers where request_id=$1::uuid and delivery_id=$2::uuid)',identifier,delivery_id):raise ValueError('PA_DATA_NOTIFICATION_SCOPE')
                await c.execute('update pa.data_requests set dispatch_id=$2::uuid where request_id=$1::uuid',identifier,str(grant['dispatch_id']))
        context={'consumer':'PA','run_id':identifier,'_lease':{'dispatch_id':str(grant['dispatch_id']),'token':str(grant['lease_token'])}}
        delivery=await self.ranges.request(RangeRequest('parquet_replay',body['instrument_id'],min_bars=300,max_bars=300),'pa-data:'+identifier,context)
        async with (await self.pool()).acquire() as c,c.transaction():
            await self.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            await c.execute("update pa.data_requests set range_delivery_id=$2::uuid,state='WAITING_DATA',reason='PA_D0_DELIVERY_REQUIRED',updated_at=clock_timestamp() where request_id=$1::uuid and state in ('QUEUED','WAITING_DATA')",identifier,delivery['delivery_id'])
        if delivery['state']!='READY':return True
        if delivery['projection_state']!='READY':return False
        snapshot,rows=await self.snapshots.read_rows(delivery['snapshot_id'],DataUse.OBSERVE)
        async with (await self.pool()).acquire() as c,c.transaction():
            await self.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            parent=await c.fetchrow('select * from pa.data_requests where request_id=$1::uuid for update',identifier)
            if parent['state']!='WAITING_DATA' or str(parent['dispatch_id'])!=str(grant['dispatch_id']):return True
            await assess_frozen_input(c,snapshot,rows,instrument_id=body['instrument_id'],technical_paper=True,minimum=300,maximum=300,provider_id='parquet_replay')
            latest=await c.fetchval('''select max(d.close_at) from market.instrument_trading_specs s join market.market_calendar_sessions d
                on d.calendar_id=s.market_calendar_id and d.calendar_version=s.market_calendar_version
                where s.instrument_id=$1 and s.effective_from<=clock_timestamp() and (s.effective_to is null or s.effective_to>clock_timestamp())
                and d.is_trading_day and d.close_at<=clock_timestamp()''',body['instrument_id'])
            if latest is None or latest!=datetime.fromisoformat(rows[-1]['close_time']):raise ValueError('PA_D0_LATEST_CLOSED_SESSION_REQUIRED')
            binding=await c.fetchrow('select state from pa.account_bindings where account_id=$1 for share',parent['account_id'])
            if binding['state']!='ACTIVE':raise ValueError('PA_ACCOUNT_PAUSED')
            ctx=await account_context(c,str(parent['account_id']),body['instrument_id']);model=body['model']
            await c.execute('''insert into pa.runs(run_id,tenant_id,idempotency_key,request,request_hash,account_id,snapshot_id,snapshot_hash,account_context,
                account_context_hash,model_configuration_hash,prompt_version,state,reason)
                values($1::uuid,$2,$3,$4::jsonb,$5,$6,$7::uuid,$8,$9::jsonb,$10,$11,$12,'ANALYZING','PA_MODEL_BUDGET_REQUIRED') on conflict(run_id) do nothing''',
                identifier,parent['tenant_id'],parent['idempotency_key'],json.dumps(body),parent['request_hash'],parent['account_id'],snapshot['snapshot_id'],snapshot['snapshot_hash'],
                json.dumps(ctx),canonical_hash(ctx),model['configuration_hash'],model['prompt_version'])
            await c.execute("update pa.data_requests set state='ANALYZING',reason=null,updated_at=clock_timestamp() where request_id=$1::uuid",identifier)
            if model['origin']=='DETERMINISTIC_FIXTURE':
                await self.enqueue_in(c,'pa-workflow',identifier,identifier+':DIAGNOSIS',{'request_id':identifier,'phase':'DIAGNOSIS'})
        return True

    async def analysis_snapshot(self,run_id):
        run=await self.get(run_id)
        if run is None:raise ValueError('PA_RUN_NOT_FOUND')
        snapshot,rows=await self.snapshots.read_rows(str(run['snapshot_id']),DataUse.OBSERVE)
        if snapshot['snapshot_hash']!=run['snapshot_hash']:raise ValueError('PA_ANALYSIS_INPUT_CHANGED')
        async with (await self.pool()).acquire() as c:
            latest=await c.fetchval('''select max(d.close_at) from market.instrument_trading_specs s join market.market_calendar_sessions d
                on d.calendar_id=s.market_calendar_id and d.calendar_version=s.market_calendar_version
                where s.instrument_id=$1 and s.effective_from<=clock_timestamp() and (s.effective_to is null or s.effective_to>clock_timestamp())
                and d.is_trading_day and d.close_at<=clock_timestamp()''',run['request']['instrument_id'])
            if latest is None or latest!=datetime.fromisoformat(rows[-1]['close_time']):raise ValueError('PA_D0_LATEST_CLOSED_SESSION_REQUIRED')
        bars=tuple(canonical_bar_from_row(row) for row in rows)
        # The model request is immutable across a charged-stage replay. Current
        # wall-clock freshness is checked above, outside this frozen timestamp.
        observed=run['created_at']
        profile=AnalysisSourceProfile('parquet_replay','REPLAY_DECISION',AnalysisMode.REPLAY_DECISION,Replayability.REPLAYABLE,
            frozenset({RunMode.PAPER}),False,False,True)
        return run,AnalysisSnapshot(str(run['snapshot_id']),run['snapshot_hash'],canonical_hash(rows),profile,bars[-1].instrument_id,
            'EQUITY','CN.SSE','1d',bars[-1].close_time,observed,'FROZEN_D0','AVAILABLE',bars[-1].source.mapping_version,bars[-1].source.transformer_version,bars,
            fixture_version='OWNED_SYNTHETIC_D0_PA_V1',artifact_sha256=run['snapshot_hash'])
