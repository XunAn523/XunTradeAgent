"""Explicit flat-account version selection; no automatic liquidation or transfer."""
import json
from decimal import Decimal

from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import DataUse,require_data_use
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.adapters.repository import WorkflowConflict
from platforms.workflow_hub.application.paper_router import BundlePaperRouter
from platforms.workflow_hub.application.paper_runtime import BundlePaperRuntime
from platforms.workflow_hub.application.runtime_successors import successor_for
from platforms.workflow_hub.domain.paper_admission import qualification_for_paper


class PaperVersions:
    def __init__(self,repository):self.repository=repository

    async def root(self,run_id):
        current=run_id;seen=set()
        for _ in range(4):
            if current in seen:raise WorkflowConflict('Paper lineage cycle is invalid')
            seen.add(current);parent=await successor_for(self.repository,current)
            if parent is None:return current
            current=parent['parent_run_id']
        raise WorkflowConflict('Paper lineage exceeds its activity budget')

    async def get(self,run_id):
        root=await self.root(run_id)
        row=await (await self.repository.pool()).fetchrow('''select l.*,b.run_id as active_run_id from workflow.paper_version_lineages l
            join workflow.paper_bindings b on b.binding_id=l.active_binding_id where root_run_id=$1::uuid''',root)
        return {**dict(row),'root_run_id':root,'active_binding_id':str(row['active_binding_id']),'active_run_id':str(row['active_run_id'])} if row else None

    @staticmethod
    def receipt(row,checksum):
        if row['request_hash']!=checksum:raise WorkflowConflict('Paper version key has different parameters')
        result=decoded(row['result'])
        if canonical_hash(result)!=row['result_hash']:raise WorkflowConflict('Paper version receipt changed')
        return result

    async def _flat(self,c,binding,report):
        account=await c.fetchrow('''select a.state,a.base_currency,b.available_cash,b.reserved_cash from trading.accounts a
            join trading.account_balances b using(account_id) where a.account_id=$1 and b.currency='CNY' for update of a,b''',binding['account_id'])
        if account is None or account['state']!='ACTIVE' or account['base_currency']!='CNY' or account['reserved_cash']!=0:
            raise WorkflowConflict('Paper version account requires reconciliation')
        pending=await c.fetchval("""select exists(select 1 from trading.orders o join trading.order_intents i using(order_intent_id)
            where i.account_id=$1 and o.status in ('ACCEPTED','PARTIALLY_FILLED'))""",binding['account_id'])
        positions=await c.fetchval('select exists(select 1 from trading.positions where account_id=$1 and net_quantity<>0)',binding['account_id'])
        lots=await c.fetchval('select exists(select 1 from trading.position_lots where account_id=$1 and remaining_quantity<>0)',binding['account_id'])
        if pending or positions or lots:raise WorkflowConflict('Paper version handoff requires flat accounts without pending orders')
        audit=await c.fetchrow('''select coalesce(sum(amount),0) as cash,count(*) as entries from trading.cash_ledger_entries where account_id=$1 and currency='CNY' ''',binding['account_id'])
        count=await c.fetchval('select count(*) from trading.orders o join trading.order_intents i using(order_intent_id) where i.account_id=$1',binding['account_id'])
        rules=await c.fetchval("select rules from trading.paper_execution_profiles where account_id=$1 and state='ACTIVE'",binding['account_id'])
        if (account['available_cash']!=audit['cash'] or account['available_cash']!=Decimal(report['financial']['cash'])
                or audit['entries']!=report['entry_count'] or count!=report['order_count']
                or rules is None or decoded(rules)!=binding['body']['execution_config']):
            raise WorkflowConflict('Paper version financial audit changed')
        return str(account['available_cash'])

    async def execute(self,target_run_id,action,key):
        from apps.workflow_service.bootstrap import paper_enabled
        if action not in {'promote','rollback'} or not 8<=len(key)<=160:raise WorkflowConflict('Invalid Paper version command')
        repo=self.repository;pool=await repo.pool();root=await self.root(target_run_id)
        if await repo.get_run(target_run_id) is None:return None
        target_id=await pool.fetchval('select binding_id from workflow.paper_bindings where run_id=$1::uuid',target_run_id)
        root_id=await pool.fetchval('select binding_id from workflow.paper_bindings where run_id=$1::uuid',root)
        if target_id is None or root_id is None:return None
        checksum=canonical_hash({'root_run_id':root,'target_run_id':target_run_id,'action':action.upper()})
        previous=await pool.fetchrow('select * from workflow.paper_version_commands where root_run_id=$1::uuid and idempotency_key=$2',root,key)
        if previous:return self.receipt(previous,checksum)
        lineage=await self.get(target_run_id);active_id=lineage['active_binding_id'] if lineage else str(root_id)
        router=BundlePaperRouter(repo,None,None,None)
        async with pool.acquire() as c:
            source=await router._binding(c,active_id);target=await router._binding(c,str(target_id))
        if source is None or target is None:return None
        edge=await successor_for(repo,target_run_id if action=='promote' else str(source['run_id']))
        # Deep audit before the switch, then compare under account locks below.
        runtime=BundlePaperRuntime(repo,None)
        try:
            reports={str(row['binding_id']):await runtime.reconcile(str(row['run_id'])) for row in (source,target)}
        except ValueError as error:raise WorkflowConflict('Paper version ledger reconciliation required') from error
        finally:await runtime.close()
        async with pool.acquire() as c,c.transaction():
            profile=await resolve_profile(c,target['provider_id'],'EQUITY')
            for bundle_id in sorted({str(source['bundle_id']),str(target['bundle_id'])}):
                await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','workflow-bundle-authority:'+bundle_id)
            await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','paper-version:'+root)
            previous=await c.fetchrow('select * from workflow.paper_version_commands where root_run_id=$1::uuid and idempotency_key=$2',root,key)
            if previous:return self.receipt(previous,checksum)
            await c.execute('''insert into workflow.paper_version_lineages(root_run_id,active_binding_id) values($1::uuid,$2::uuid)
                on conflict do nothing''',root,root_id)
            current=await c.fetchrow('select * from workflow.paper_version_lineages where root_run_id=$1::uuid for update',root)
            if str(current['active_binding_id'])!=active_id:raise WorkflowConflict('Paper active version changed; refresh before switching')
            source=await router._binding(c,active_id,lock=True);target=await router._binding(c,str(target_id),lock=True)
            if str(source['binding_id'])==str(target['binding_id']):raise WorkflowConflict('Paper target is already the selected version')
            expected_parent=str(source['run_id']) if action=='promote' else target_run_id
            if edge is None or edge['parent_run_id']!=expected_parent:raise WorkflowConflict('Only direct parent/child Paper version handoffs are supported')
            if (any(source[name]!=target[name] for name in ('provider_id','instrument_id','timeframe'))
                    or source['body'].get('clock_evidence','WALL_CLOCK_ONLY')!=target['body'].get('clock_evidence','WALL_CLOCK_ONLY')):
                raise WorkflowConflict('Paper source or clock scope differs')
            if not paper_enabled():raise WorkflowConflict('Workflow Paper deployment is disabled')
            if target['state']=='REVOKED' or target['workflow_state'] in {'PAUSED','CANCELLED','FAILED','BUDGET_EXHAUSTED','NO_QUALIFIED_CANDIDATE'}:
                raise WorkflowConflict('Target workflow does not allow Paper execution')
            qualification_for_paper(target,target['checked_at'])
            for use in (DataUse.FACTOR,DataUse.PAPER,DataUse.ORDER_INTENT):
                require_data_use(target['provider_id'],use,profile=profile,frozen=target['body']['source_proof']['data_use'])
            balances={}
            for row in sorted((source,target),key=lambda item:str(item['account_id'])):
                balances[str(row['account_id'])]=await self._flat(c,row,reports[str(row['binding_id'])])
            now=await c.fetchval('select clock_timestamp()');qualification_for_paper(target,now)
            command=new_uuid7();revision=current['revision']+1
            for row,operation,state in ((source,'PAUSE','PAUSED'),(target,'RESUME','ACTIVE')):
                result={'switch_command_id':command,'binding_id':str(row['binding_id']),'action':operation,'state':state,
                    'state_changed':True,'recorded_at':now.isoformat(),'existing_positions':'FLAT_VERIFIED','live_qualified':False}
                await c.execute('''insert into workflow.paper_binding_commands(command_id,binding_id,source,action,state_changed,idempotency_key,
                    request_hash,result,result_hash,created_at) values($1::uuid,$2,'BINDING',$3,true,$4,$5,$6::jsonb,$7,$8)''',new_uuid7(),row['binding_id'],
                    operation,'version-switch:'+command+':'+operation,checksum,json.dumps(result),canonical_hash(result),now)
                await c.execute('update workflow.paper_bindings set state=$2 where binding_id=$1',row['binding_id'],state)
            await c.execute('''update workflow.paper_version_lineages set active_binding_id=$2::uuid,revision=$3,updated_at=$4 where root_run_id=$1::uuid''',root,target_id,revision,now)
            result={'command_id':command,'root_run_id':root,'action':action.upper(),'from_run_id':str(source['run_id']),
                'active_run_id':target_run_id,'active_binding_id':str(target_id),'revision':revision,'recorded_at':now.isoformat(),
                'account_cash':balances,'funding_policy':'SEPARATE_ACCOUNTS_NO_TRANSFER','positions':'FLAT_VERIFIED',
                'signal_boundary':'ONLY_TARGETS_ACCEPTED_AFTER_THIS_RESUME','live_qualified':False}
            await c.execute('''insert into workflow.paper_version_commands(command_id,root_run_id,idempotency_key,request_hash,result,result_hash,created_at)
                values($1::uuid,$2::uuid,$3,$4,$5::jsonb,$6,$7)''',command,root,key,checksum,json.dumps(result),canonical_hash(result),now)
            return result
