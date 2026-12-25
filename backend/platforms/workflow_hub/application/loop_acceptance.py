"""Observe existing Paper evidence; no task, authority, order or model admission."""
from decimal import Decimal
from datetime import datetime
import re
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.adapters.analytics import AnalyticsUnavailable
from platforms.data_hub.application.data_policy import read_profile
from platforms.data_hub.domain.data_use import DataUse,DataUseDeniedError,require_data_use
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.application.paper_runtime import BundlePaperRuntime
from platforms.workflow_hub.application.pa_inputs import PAInputs
from platforms.workflow_hub.application.pa_feedback import PAFeedback
from platforms.workflow_hub.application.pa_management import PAManagement
from platforms.workflow_hub.application.pa_plans import checked
from platforms.workflow_hub.domain.paper_reconciliation import runtime_dates
from platforms.workflow_hub.domain.paper_admission import qualification_for_paper

def gate(name,state,reason,**evidence):return {'name':name,'state':state,'reason':reason,'evidence':evidence}
def state(gates):return 'FAIL' if not gates or any(g['state'] not in {'PASS','WAIT'} for g in gates) else 'WAIT' if any(g['state']=='WAIT' for g in gates) else 'PASS'
def safe_code(error):
    return str(error) if re.fullmatch('[A-Z][A-Z0-9_]{2,120}',str(error)) else type(error).__name__

_PROPOSAL_RECEIPTS = """
    select s.result,s.result_hash as receipt_hash,r.metadata,r.metadata_hash,r.result_hash,
           r.result_id,c.call_id,c.origin,c.state,c.response,c.response_hash,c.completed_at
    from workflow.steps s
    left join workflow.research_results r on r.run_id=s.run_id
        and r.generation=s.generation and r.kind='ROLE_EVALUATION'
    left join workflow.model_calls c on c.run_id=s.run_id and c.generation=s.generation
    where s.run_id=$1::uuid and s.stage='FACTOR_SEARCH' and s.state='SUCCEEDED'
    order by s.generation
"""


def proposal_gate(rows, *, verified_parent=False):
    """Only checked, accepted proposals from this run qualify as direct model evidence."""
    verified = inherited = 0
    for row in rows:
        if row['result_id'] is None:
            continue
        step, meta = decoded(row['result']), decoded(row['metadata'])
        if (not isinstance(step, dict) or not isinstance(meta, dict)
                or canonical_hash(step) != row['receipt_hash'] or canonical_hash(meta) != row['metadata_hash']):
            raise ValueError('A_PROPOSAL_RECEIPT_INTEGRITY')
        refs = step.get('references')
        if (not isinstance(refs, dict) or refs.get('role_result_id') != str(row['result_id'])
                or refs.get('role_result_hash') != row['result_hash']):
            raise ValueError('A_PROPOSAL_RESULT_IDENTITY_DIFFERS')
        if verified_parent and meta.get('proposal_origin') == 'FROZEN_PARENT_COMPONENTS' and row['call_id'] is None:
            inherited += 1
            continue
        if row['call_id'] is None or row['state'] != 'SUCCEEDED' or row['completed_at'] is None:
            continue
        response = decoded(row['response'])
        if (not isinstance(response, dict) or canonical_hash(response) != row['response_hash']
                or meta.get('model_call_id') != str(row['call_id'])
                or meta.get('proposal_origin') != row['origin']
                or meta.get('model_response_hash') != row['response_hash']):
            raise ValueError('A_PROPOSAL_MODEL_IDENTITY_DIFFERS')
        if row['origin'] == 'LLM_API':
            verified += 1
    ok = bool(rows) and verified + inherited == len(rows)
    return gate('a_model_proposals', 'PASS' if ok else 'WAIT',
                'A_REAL_MODEL_PROPOSALS_VERIFIED' if ok else 'A_REAL_MODEL_PROPOSAL_EVIDENCE_REQUIRED',
                accepted_steps=len(rows), verified_calls=verified, verified_inherited_steps=inherited)


async def proposal_lineage(conn, run_id, seen=()):
    """Follow the checked source of a reused combination. Re-mining still needs its own call."""
    if run_id in seen or len(seen) > 32:
        raise ValueError('A_PROPOSAL_LINEAGE_INVALID')
    rows = await conn.fetch(_PROPOSAL_RECEIPTS, run_id)
    link = await conn.fetchrow('''select u.parent_run_id,u.body,u.body_hash from workflow.runtime_successors u
        join workflow.runs p on p.run_id=u.parent_run_id and p.tenant_id=$2::uuid
        where u.child_run_id=$1::uuid''', run_id, LOCAL_TENANT_ID)
    if not link or not rows:
        return proposal_gate(rows)
    body = decoded(link['body'])
    if not isinstance(body, dict) or canonical_hash(body) != link['body_hash']:
        raise ValueError('A_SUCCESSOR_RECEIPT_INTEGRITY')
    meta = decoded(rows[0]['metadata'])
    if not meta:
        return proposal_gate(rows)
    if (meta.get('runtime_successor_hash') != link['body_hash']
            or meta.get('parent_role_result_hash') != body.get('parent_role_result_hash')
            or meta.get('parent_model_call_id') != body.get('parent_model_call_id')):
        raise ValueError('A_SUCCESSOR_PROPOSAL_SOURCE_DIFFERS')
    inherited = body.get('action') == 'COMBINATION'
    if inherited:
        if (meta.get('proposal_origin') != 'FROZEN_PARENT_COMPONENTS' or meta.get('model_call_id') is not None
                or meta.get('model_response_hash') != canonical_hash({'proposals': body['source_proposals']})):
            raise ValueError('A_FROZEN_PROPOSALS_DIFFER')
    elif body.get('action') != 'FACTOR_SEARCH':
        raise ValueError('A_SUCCESSOR_DECISION_DIFFERS')
    parent = str(link['parent_run_id'])
    parent_rows = await conn.fetch(_PROPOSAL_RECEIPTS, parent)
    if not any(r['result_hash'] == body.get('parent_role_result_hash')
               and decoded(r['metadata']).get('model_call_id') == body.get('parent_model_call_id')
               for r in parent_rows if r['metadata']):
        raise ValueError('A_SUCCESSOR_PARENT_RESULT_MISSING')
    source = await proposal_lineage(conn, parent, (*seen, run_id))
    result = proposal_gate(rows, verified_parent=inherited and source['state'] == 'PASS')
    if source['state'] != 'PASS':
        return gate('a_model_proposals', 'WAIT', 'A_PARENT_MODEL_PROPOSAL_EVIDENCE_REQUIRED')
    return result


_PA_ACCEPTED = """
    select s.stage,s.metadata,s.metadata_hash,s.result_hash,s.projection_id
    from pa.stage_results s join pa.runs r using(run_id)
    join core.analytics_projections p on p.projection_id=s.projection_id and p.tenant_id=r.tenant_id
        and p.kind='pa-analysis' and p.aggregate_id=s.result_id::text and p.state='READY'
        and p.published_at is not null and p.series_counts->>'stages'='1'
    where s.run_id=$1::uuid and r.tenant_id=$2::uuid
        and s.metadata->>'stage'=s.stage and s.metadata->>'run_id'=s.run_id::text
        and s.metadata->>'origin'='LLM_API' and r.request#>>'{model,origin}'='LLM_API'
        and s.metadata->>'model_configuration_hash'=r.model_configuration_hash
        and s.metadata->>'snapshot_hash'=r.snapshot_hash
        and s.metadata->>'account_context_hash'=r.account_context_hash
        and s.metadata->>'prompt_version'=r.prompt_version
        and exists(select from pa.model_calls c where c.run_id=s.run_id and c.stage=s.stage
            and c.origin='LLM_API' and c.state='SUCCEEDED' and c.completed_at<=s.created_at)
        and (s.stage='DIAGNOSIS' or (s.stage='DECISION' and exists(
            select from pa.plan_versions v where v.run_id=s.run_id and v.origin='PA_ORIGINAL'
                and v.analysis_evidence_hash=s.result_hash and v.body->>'action'=s.metadata#>>'{payload,trade_action}')))
"""


async def pa_stage_gate(calls, accepted, analytics):
    for call in calls:
        if call['state'] == 'SUCCEEDED':
            checked(call, 'response', 'response_hash')
    verified = set()
    for stage in accepted:
        metadata = checked(stage, 'metadata', 'metadata_hash')
        points = await analytics.read_points(str(stage['projection_id']), 'stages', 0, 1)
        if len(points) != 1 or canonical_hash(metadata | {'series': {'stages': points}}) != stage['result_hash']:
            raise ValueError('PA_ANALYSIS_CH_IDENTITY')
        verified.add(stage['stage'])
    ok = verified == {'DIAGNOSIS', 'DECISION'}
    return gate('pa_model_stages', 'PASS' if ok else 'WAIT',
                'PA_TWO_REAL_MODEL_STAGES_VERIFIED' if ok else 'PA_REAL_MODEL_STAGE_EVIDENCE_REQUIRED')


def latest_cycle_includes(fills, run_id):
    """A separate exit plan may close the position. Ignore older, already flat cycles."""
    quantity = Decimal(0)
    included = False
    for fill in fills:
        if not quantity:
            included = False
        if fill['side'] not in ('BUY', 'SELL') or not fill['plan_run']:
            return False
        included |= fill['plan_run'] == str(run_id)
        quantity += fill['quantity'] if fill['side'] == 'BUY' else -fill['quantity']
        if quantity < 0:
            return False
    return included and not quantity


class LoopAcceptance:
    def __init__(self,database_url):
        self.repo=WorkflowRepository(database_url);self.runtime=BundlePaperRuntime(self.repo,None)
        self.pa=PAInputs(database_url,None)
        self.feedback=PAFeedback(self.pa,self.runtime.results.analytics,self.runtime.writer.ledger)

    async def workflow_a(self,run_id):
        gates=[];pool=await self.repo.pool()
        run=await pool.fetchrow('select state,stage,reason,generation from workflow.runs where run_id=$1::uuid and tenant_id=$2::uuid',run_id,LOCAL_TENANT_ID)
        if run is None:return [gate('a_run','FAIL','A_RUN_NOT_FOUND')]
        report=await self.runtime.reconcile(run_id,read_only=True)
        if report is None:return [gate('a_binding','WAIT','QUALIFIED_PAPER_BINDING_REQUIRED',run=dict(run))]
        binding=report['binding'];gates.append(gate('a_finance','PASS','A_FINANCIAL_REPLAY_MATCHED',**{k:v for k,v in report['financial'].items() if k!='points'}))
        if binding['provider_id']!='parquet_replay':raise ValueError('A_SYNTHETIC_PAPER_SCOPE_REQUIRED')
        async with pool.acquire() as c,c.transaction(isolation='repeatable_read',readonly=True):
            gates.append(await proposal_lineage(c, str(run_id)))
            profile=await read_profile(c,binding['provider_id'],'EQUITY')
            calendar=binding['body']['source_proof']['calendar']
            resumed=await c.fetchval("select max(created_at) from workflow.paper_binding_commands where binding_id=$1 and state_changed and action='RESUME'",binding['binding_id'])
            threshold=max(binding['created_at'],binding['effective_from'],resumed or binding['created_at'])
            candidates=await c.fetch('''select trading_date,open_at,close_at from market.market_calendar_sessions where calendar_id=$1 and calendar_version=$2
                and is_trading_day and open_at>=$3 order by open_at limit 3''',calendar['market_calendar_id'],calendar['version'],threshold)
            projections={str(r['projection_id']):r['state'] for r in await c.fetch('''select p.projection_id,p.state from workflow.paper_sessions s
                join core.analytics_projections p using(projection_id) where s.binding_id=$1''',binding['binding_id'])}
        try:
            qualification_for_paper(binding,report['now'])
            if profile is None:raise ValueError('A_CURRENT_SOURCE_PROFILE_REQUIRED')
            for use in (DataUse.FACTOR,DataUse.PAPER,DataUse.ORDER_INTENT):require_data_use(binding['provider_id'],use,profile=profile,frozen=binding['body']['source_proof']['data_use'])
            if binding['state']!='ACTIVE' or binding['workflow_state'] in {'PAUSED','CANCELLED','FAILED','BUDGET_EXHAUSTED'}:raise ValueError('A_CURRENT_BINDING_PAUSED')
            gates.append(gate('a_authority','PASS','A_CURRENT_AUTHORITY_VALID',valid_until=binding['valid_to']))
        except (ValueError,DataUseDeniedError) as error:gates.append(gate('a_authority','WAIT',safe_code(error)))
        reason=runtime_dates(binding,report['expected'],report['selected'],report['now'])
        actual=0 if reason else len(report['selected'])
        gates.append(gate('a_actual_dates','WAIT' if reason else 'PASS',reason or 'A_ACTUAL_RUNTIME_DATES_VERIFIED',
            verified_window_sessions=actual,observed_sessions=len(report['selected']),required_sessions=3,
            clock_evidence=binding['body'].get('clock_evidence','WALL_CLOCK_ONLY'),candidate_sessions=[dict(r) for r in candidates],run=dict(run)))
        published=0
        for session in report['selected']:
            if projections.get(str(session['projection_id']))!='READY':continue
            points=await self.runtime.results.analytics.read_points(str(session['projection_id']),'sessions',0,1)
            if points!=[session['receipt']]:raise ValueError('A_SESSION_CH_RECEIPT_DIFFERS')
            published+=1
        gates.append(gate('a_session_projection','PASS' if published==3 else 'WAIT','A_SESSION_CH_VERIFIED' if published==3 else 'A_THREE_SESSION_PROJECTIONS_REQUIRED',verified=published,required=3))
        if reason:
            gates.append(gate('a_runtime_feedback','WAIT','A_VERIFIED_RUNTIME_WINDOW_REQUIRED'));return gates
        root=await self.runtime.results.get(run_id,run['generation'],'PAPER_RUNTIME')
        contrast=await self.runtime.results.get(run_id,run['generation'],'RUNTIME_CONTRAST')
        plan=await pool.fetchrow('select * from workflow.runtime_feedback_plans where run_id=$1::uuid',run_id)
        if root is None or contrast is None or plan is None or root['projection_state']!='READY' or contrast['projection_state']!='READY':
            gates.append(gate('a_runtime_feedback','WAIT','A_RUNTIME_FEEDBACK_PROJECTION_REQUIRED'));return gates
        root=await self.runtime.results.get(run_id,run['generation'],'PAPER_RUNTIME',include_series=True)
        contrast=await self.runtime.results.get(run_id,run['generation'],'RUNTIME_CONTRAST',include_series=True)
        body=checked(plan,'body','body_hash');decision=contrast['metadata']['decision']
        refs=[{'session_id':str(r['session_id']),'receipt_hash':r['receipt_hash'],'projection_id':str(r['projection_id'])} for r in report['selected']]
        if (root['body'].get('clock_evidence')!='WALL_CLOCK_ONLY' or root['body'].get('actual_session_count')!=3
                or root['body'].get('session_refs')!=refs or body['runtime_result_hash']!=root['result_hash']
                or contrast['metadata']['feedback_plan_hash']!=plan['body_hash'] or decision.get('scope')!='RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT'):
            raise ValueError('A_RUNTIME_FEEDBACK_IDENTITY_DIFFERS')
        gates.append(gate('a_runtime_feedback','PASS','A_SCOPED_FEEDBACK_VERIFIED',decision=decision))
        if decision['action']=='OBSERVE':
            gates.append(gate('a_loop_outcome','PASS' if run['state']=='COMPLETED' else 'WAIT','A_NO_SUPPORTED_CHANGE_STOPPED' if run['state']=='COMPLETED' else 'A_FEEDBACK_FINALIZATION_REQUIRED'))
        else:
            child=await pool.fetchrow('select * from workflow.runtime_successors where parent_run_id=$1::uuid',run_id)
            if child is None:gates.append(gate('a_loop_outcome','WAIT','A_AUTHORIZED_SUCCESSOR_REQUIRED',run=dict(run)))
            else:
                child_body=checked(child,'body','body_hash')
                if child_body['action']!=decision['action']:raise ValueError('A_SUCCESSOR_DECISION_DIFFERS')
                outcome=await self.successor_outcome(run_id,str(child['child_run_id']),binding,profile)
                gates.append(outcome)
                if outcome['state']=='PASS':
                    async with pool.acquire() as c,c.transaction(isolation='repeatable_read',readonly=True):
                        lineage=await proposal_lineage(c,str(child['child_run_id']))
                    gates.append(dict(lineage,name='a_successor_model_proposals'))
                    # The retired parent's seven-day qualification need not
                    # outlive the new future holdout. Check the selected child.
                    gates=[gate('a_authority','PASS','A_ACTIVE_SUCCESSOR_AUTHORITY_VERIFIED') if g['name']=='a_authority' else g for g in gates]
        return gates

    async def successor_outcome(self,parent_id,child_id,parent,profile):
        pool=await self.repo.pool();child=await pool.fetchrow('select generation from workflow.runs where run_id=$1::uuid',child_id)
        independent=await self.runtime.results.get(child_id,child['generation'],'INDEPENDENT_BUNDLE')
        pending=lambda:gate('a_loop_outcome','WAIT','A_SUCCESSOR_VALIDATION_AND_EXPLICIT_HANDOFF_REQUIRED',child_run_id=child_id)
        if independent is None or independent['projection_state']!='READY':return pending()
        independent=await self.runtime.results.get(child_id,child['generation'],'INDEPENDENT_BUNDLE',include_series=True)
        metadata=independent['metadata']
        if metadata.get('feedback_allowed') is not False or not metadata.get('future_input_manifest_hash'):raise ValueError('A_SUCCESSOR_FUTURE_VALIDATION_REQUIRED')
        if metadata['qualification']['passed'] is not True:return pending()
        report=await self.runtime.reconcile(child_id,read_only=True)
        if report is None:return pending()
        target=report['binding']
        qualification=await pool.fetchrow('select independent_result_id,independent_result_hash from workflow.bundle_qualifications where qualification_id=$1',target['qualification_id'])
        if (str(qualification['independent_result_id'])!=independent['result_id'] or qualification['independent_result_hash']!=independent['result_hash']):raise ValueError('A_SUCCESSOR_QUALIFICATION_IDENTITY_DIFFERS')
        if (target['body'].get('clock_evidence','WALL_CLOCK_ONLY')!='WALL_CLOCK_ONLY'
                or any(target[k]!=parent[k] for k in ('provider_id','instrument_id','timeframe'))):raise ValueError('A_SUCCESSOR_SCOPE_DIFFERS')
        command=await pool.fetchrow('''select x.* from workflow.paper_version_commands x join workflow.paper_version_lineages l using(root_run_id)
            where x.result->>'from_run_id'=$1 and x.result->>'active_run_id'=$2 and x.result->>'action'='PROMOTE'
            and l.active_binding_id=$3 order by x.created_at desc limit 1''',parent_id,child_id,target['binding_id'])
        if command is None:return pending()
        receipt=checked(command,'result','result_hash')
        if receipt.get('positions')!='FLAT_VERIFIED' or receipt.get('funding_policy')!='SEPARATE_ACCOUNTS_NO_TRANSFER':raise ValueError('A_VERSION_HANDOFF_RECEIPT_DIFFERS')
        try:
            qualification_for_paper(target,report['now'])
            if target['state']!='ACTIVE':return pending()
            if profile is None:return pending()
            for use in (DataUse.FACTOR,DataUse.PAPER,DataUse.ORDER_INTENT):require_data_use(target['provider_id'],use,profile=profile,frozen=target['body']['source_proof']['data_use'])
        except (ValueError,DataUseDeniedError):return pending()
        return gate('a_loop_outcome','PASS','A_SUCCESSOR_VALIDATED_AND_SELECTED',child_run_id=child_id,command_id=str(command['command_id']))

    async def workflow_pa(self,run_id):
        body=await self.feedback.collect(run_id,read_only=True);pool=await self.pa.pool()
        gates=[gate('pa_finance','PASS','PA_FINANCIAL_REPLAY_MATCHED',**body['financial'])]
        async with pool.acquire() as c,c.transaction(isolation='repeatable_read',readonly=True):
            run=await c.fetchrow('select state,reason from pa.runs where run_id=$1::uuid and tenant_id=$2::uuid',run_id,LOCAL_TENANT_ID)
            if await c.fetchval('select provider_id from pa.account_bindings where account_id=$1::uuid',body['account_id'])!='parquet_replay':raise ValueError('PA_SYNTHETIC_PAPER_SCOPE_REQUIRED')
            calls=await c.fetch('select * from pa.model_calls where run_id=$1::uuid order by stage',run_id)
            accepted=await c.fetch(_PA_ACCEPTED,run_id,LOCAL_TENANT_ID)
            row=await c.fetchrow('''select r.*,p.state as projection_state from pa.reconciliations r join core.analytics_projections p using(projection_id)
                where r.run_id=$1::uuid order by r.created_at desc limit 1''',run_id)
            fills=await c.fetch('''select f.fill_id,f.execution_bar_open,d.created_at as decision_at,s.close_at,
                coalesce(parent.created_at,i.created_at) as accepted_at, i.side, f.quantity,
                v.run_id::text as plan_run
                from trading.fills f join trading.orders o using(order_id) join trading.order_intents i using(order_intent_id)
                left join trading.orders po on po.order_id=nullif(i.execution_context#>>'{protection,origin_order_id}','')::uuid
                left join trading.order_intents parent on parent.order_intent_id=po.order_intent_id
                left join pa.plan_versions v on v.plan_id::text=coalesce(parent.execution_context,i.execution_context)#>>'{pa_plan,plan_id}'
                    and v.run_id::text=coalesce(parent.execution_context,i.execution_context)#>>'{pa_plan,run_id}'
                    and v.plan_hash=coalesce(parent.execution_context,i.execution_context)#>>'{pa_plan,plan_hash}'
                    and exists(select from pa.approvals ap join pa.runs ar on ar.run_id=ap.run_id
                        where ap.run_id=v.run_id and ap.plan_id=v.plan_id and ar.account_id=i.account_id
                          and ap.approval_id::text=coalesce(parent.execution_context,i.execution_context)#>>'{pa_plan,approval_id}')
                left join trading.paper_execution_decisions d using(fill_id)
                left join market.market_calendar_sessions s on s.calendar_id=i.execution_context->>'calendar_id'
                    and s.calendar_version=i.execution_context->>'calendar_version' and s.open_at=f.execution_bar_open and s.is_trading_day
                where i.account_id=$1::uuid order by f.execution_bar_open,f.fill_id limit 10001''',body['account_id'])
        if row is None or row['projection_state']!='READY':gates.append(gate('pa_feedback','WAIT','PA_PUBLISHED_RECONCILIATION_REQUIRED'))
        else:
            frozen=checked(row,'body','body_hash');points=await self.runtime.results.analytics.read_points(str(row['projection_id']),'reconciliations',0,1)
            if points!=[frozen]:raise ValueError('PA_RECONCILIATION_CH_DIFFERS')
            fresh=frozen['financial']==body['financial']
            gates.append(gate('pa_feedback','PASS' if fresh else 'WAIT','PA_CURRENT_CH_FEEDBACK_VERIFIED' if fresh else 'PA_CURRENT_RECONCILIATION_REQUIRED'))
        gates.append(await pa_stage_gate(calls,accepted,self.runtime.results.analytics))
        now=datetime.fromisoformat(body['observed_at'])
        actual=sum(r['close_at'] is not None and r['decision_at'] is not None and r['accepted_at']<=r['execution_bar_open'] and r['close_at']<=r['decision_at']<=now for r in fills)
        attributable=run['reason']!='PA_NO_TRADE' and latest_cycle_includes(fills,run_id)
        complete=(attributable and actual>=2 and actual==len(fills) and Decimal(body['financial']['quantity'])==0
                  and not body['account_context']['pending_orders'] and not body['account_context']['protection'])
        gates.append(gate('pa_actual_roundtrip','PASS' if complete else 'WAIT','PA_NATURAL_ROUNDTRIP_VERIFIED' if complete else 'PA_NATURAL_ROUNDTRIP_EVIDENCE_REQUIRED',
            fill_count=len(fills),wall_clock_eligible_fills=actual,financial_scope=body['financial_scope'],
            linked_to_latest_cycle=attributable,run=dict(run),no_trade_is_valid_result=run['reason']=='PA_NO_TRADE'))
        return gates

    async def inspect(self,a_run_id,pa_run_id):
        gates=[]
        for name,identifier,method in [('a',a_run_id,self.workflow_a),('pa',pa_run_id,self.workflow_pa)]:
            try:gates.extend(await method(identifier))
            except AnalyticsUnavailable:gates.append(gate(name+'_inspection','WAIT','ANALYTICS_UNAVAILABLE'))
            except ValueError as error:gates.append(gate(name+'_inspection','FAIL',safe_code(error)))
        budgets=(await PAManagement(self.pa).snapshot())['budgets']
        return {'version':'workflow-loop-acceptance-v1','scope':'LIVE_SYNTHETIC_PAPER_OBSERVATION','state':state(gates),
            'observed_at':await (await self.repo.pool()).fetchval('select clock_timestamp()'),'a_run_id':a_run_id,'pa_run_id':pa_run_id,
            'gates':gates,'budgets':budgets,'new_model_calls':0,'live_qualified':False,'real_alpha_qualified':False,
            'snapshot_scope':'PER_ACCOUNT_READ_ONLY_REPEATABLE_READ_AND_PUBLISHED_CH'}

    async def close(self):await self.pa.close();await self.runtime.close();await self.repo.close()
