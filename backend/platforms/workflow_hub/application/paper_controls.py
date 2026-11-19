"""Append-only Paper controls, independent of research completion."""
import json

from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import DataUse,require_data_use
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.domain.paper_admission import qualification_for_paper


async def execution_control(connection,binding_id,target,opened):
    """A midday resume cannot execute a paused opening or revive old rebalance."""
    at_open=await connection.fetchval('''select action from workflow.paper_binding_commands where binding_id=$1
        and state_changed and created_at<=$2 order by sequence desc limit 1''',binding_id,opened)
    if at_open in {'PAUSE','CANCEL'}:return False,False
    resumed=await connection.fetchval('''select created_at from workflow.paper_binding_commands
        where binding_id=$1 and state_changed and action='RESUME' order by sequence desc limit 1''',binding_id)
    fresh=resumed is None or (target['accepted_at']>=resumed and target['recorded_at']>=resumed)
    return True,fresh


class BundlePaperControls:
    def __init__(self,repository):self.repository=repository

    async def execute(self,run_id,action,key):
        from platforms.workflow_hub.application.paper_router import BundlePaperRouter
        if action not in {'pause','resume'}:raise WorkflowConflict('Unsupported Paper binding command')
        if not 8<=len(key)<=160 or key.startswith('workflow-control:'):raise WorkflowConflict('Invalid Paper command identity')
        operation=action.upper();router=BundlePaperRouter(self.repository,None,None,None)
        async with (await self.repository.pool()).acquire() as c,c.transaction():
            identifier=await c.fetchval('select binding_id from workflow.paper_bindings where run_id=$1::uuid',run_id)
            if identifier is None:return None
            initial=await router._binding(c,str(identifier))
            # Lock ordering is the same as consumer and direct ledger recovery.
            profile=await resolve_profile(c,initial['provider_id'],'EQUITY')
            await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','workflow-bundle-authority:'+str(initial['bundle_id']))
            binding=await router._binding(c,str(identifier),lock=True)
            identity=canonical_hash({'run_id':run_id,'binding_id':str(identifier),'action':operation})
            previous=await c.fetchrow("select * from workflow.paper_binding_commands where binding_id=$1 and source='BINDING' and idempotency_key=$2",identifier,key)
            if previous:
                if previous['request_hash']!=identity:raise WorkflowConflict('Paper command key has different parameters')
                result=decoded(previous['result'])
                if canonical_hash(result)!=previous['result_hash']:raise WorkflowConflict('Paper command receipt integrity check failed')
                return result
            if binding['state']=='REVOKED':raise WorkflowConflict('Revoked Paper binding cannot be controlled')
            state='PAUSED' if action=='pause' else 'ACTIVE'
            if action=='resume':
                from apps.workflow_service.bootstrap import paper_enabled
                if not paper_enabled():raise WorkflowConflict('Workflow Paper deployment is disabled')
                qualification_for_paper(binding,binding['checked_at'])
                if binding['workflow_state'] in {'PAUSED','CANCELLED','FAILED','BUDGET_EXHAUSTED','NO_QUALIFIED_CANDIDATE'}:
                    raise WorkflowConflict('Parent workflow must allow Paper execution')
                for use in (DataUse.FACTOR,DataUse.PAPER,DataUse.ORDER_INTENT):
                    require_data_use(binding['provider_id'],use,profile=profile,frozen=binding['body']['source_proof']['data_use'])
                await c.fetchrow('select account_id from trading.accounts where account_id=$1 for update',binding['account_id'])
                account=await c.fetchrow('''select a.state,a.base_currency,b.available_cash,b.reserved_cash from trading.accounts a
                    join trading.account_balances b using(account_id) where a.account_id=$1 and b.currency='CNY' ''',binding['account_id'])
                policy=await c.fetchval("select rules from trading.paper_execution_profiles where account_id=$1 and state='ACTIVE'",binding['account_id'])
                cash=await c.fetchval("select coalesce(sum(amount),0) from trading.cash_ledger_entries where account_id=$1 and currency='CNY'",binding['account_id'])
                if (account is None or account['state']!='ACTIVE' or account['base_currency']!='CNY' or account['reserved_cash']!=0
                        or account['available_cash']!=cash or policy is None or decoded(policy)!=binding['body']['execution_config']):
                    raise WorkflowConflict('Paper account or execution profile requires reconciliation')
                if await c.fetchval('''select exists(select 1 from trading.orders o join trading.order_intents i using(order_intent_id)
                    where i.account_id=$1 and o.status in ('ACCEPTED','PARTIALLY_FILLED'))''',binding['account_id']):
                    raise WorkflowConflict('Paper pending orders require reconciliation')
                quantities=await c.fetchval('''select coalesce(sum(net_quantity),0) from trading.positions where account_id=$1''',binding['account_id'])
                lots=await c.fetchval('''select coalesce(sum(remaining_quantity),0) from trading.position_lots where account_id=$1''',binding['account_id'])
                foreign=await c.fetchval('''select exists(select 1 from trading.positions where account_id=$1
                    and instrument_id<>$2 and net_quantity<>0) or exists(select 1 from trading.position_lots where account_id=$1
                    and remaining_quantity>0 and (instrument_id<>$2 or side<>'BUY' or execution_session is null))''',binding['account_id'],binding['instrument_id'])
                if quantities!=lots or quantities<0 or foreign:raise WorkflowConflict('Paper positions require reconciliation')
                checked=await c.fetchval('select clock_timestamp()')
                qualification_for_paper(binding,checked)
                for use in (DataUse.FACTOR,DataUse.PAPER,DataUse.ORDER_INTENT):
                    require_data_use(binding['provider_id'],use,profile={**profile,'authorization_checked_at':checked},frozen=binding['body']['source_proof']['data_use'])
            now=await c.fetchval('select clock_timestamp()');command=new_uuid7();changed=binding['state']!=state
            result={'command_id':command,'binding_id':str(identifier),'run_id':run_id,'action':operation,'state':state,
                'state_changed':changed,'recorded_at':now.isoformat(),'existing_positions':'RETAINED','live_qualified':False}
            await c.execute('''insert into workflow.paper_binding_commands(command_id,binding_id,source,action,state_changed,
                idempotency_key,request_hash,result,result_hash,created_at) values($1::uuid,$2,'BINDING',$3,$4,$5,$6,$7::jsonb,$8,$9)''',
                command,identifier,operation,changed,key,identity,json.dumps(result),canonical_hash(result),now)
            await c.execute('update workflow.paper_bindings set state=$2 where binding_id=$1',identifier,state)
            return result
