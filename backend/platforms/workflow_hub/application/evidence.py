"""Bounded operator read model. Never expose grants' authority or provider packets."""
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.workflow_hub.adapters.repository import WorkflowConflict


# These are server-computed research outputs, not raw model responses or prompts.
SUMMARY_FIELDS = {'version','scope','qualification','covered_roles','candidates','rejections',
    'reports','bundles','header','bundle_hash','report_hash','feedback_allowed','clock_evidence',
    'actual_session_count','reconciled','reason','decision','selection','action','target_role',
    'real_alpha_qualified','live_qualified','financial','minimum_runtime_sessions','trials','selected_bundle_hash',
    'robustness','backtest_count'}


class WorkflowEvidence:
    def __init__(self,repository):self.repository=repository

    async def get(self,run_id):
        pool=await self.repository.pool()
        async with pool.acquire() as c,c.transaction(isolation='repeatable_read',readonly=True):
            if await c.fetchval('select exists(select 1 from workflow.runs where run_id=$1::uuid)',run_id) is False:return None
            budget=await c.fetchrow('''select g.authorized_cny,g.committed_cny,g.reserved_cny,p.max_runs,p.max_model_requests,p.max_backtests,
                (select count(*) from workflow.campaign_members where grant_id=g.grant_id) as activities,
                (select count(*) from workflow.model_calls where grant_id=g.grant_id) as model_calls,
                (select coalesce(sum(b.trial_count),0) from workflow.backtest_admissions b join workflow.campaign_members m using(run_id)
                    where m.grant_id=g.grant_id) as backtests
                from workflow.campaign_members m join workflow.model_grants g using(grant_id)
                join workflow.model_campaigns p using(grant_id) where m.run_id=$1::uuid''',run_id)
            if budget:
                budget=dict(budget)
                if await c.fetchval("select to_regclass('pa.activity_extensions') is not null"):
                    effective=await c.fetchval('select pa.activity_limit(grant_id) from workflow.campaign_members where run_id=$1::uuid',run_id)
                    budget['base_max_runs']=budget['max_runs'];budget['pa_additional_activities']=effective-budget['max_runs'];budget['max_runs']=effective
                if await c.fetchval("select to_regclass('pa.model_authorizations') is not null"):
                    extra=await c.fetchrow('''select count(*) as activities,(select count(*) from pa.model_calls where grant_id=m.grant_id) as calls
                        from workflow.campaign_members m join pa.model_authorizations p using(grant_id) where m.run_id=$1::uuid group by m.grant_id''',run_id)
                    budget['pa_activities']=extra['activities'] if extra else 0
                    budget['pa_model_calls']=extra['calls'] if extra else 0
                    budget['activities']+=budget['pa_activities'];budget['model_calls']+=budget['pa_model_calls']
            calls=await c.fetch('''select call_id,generation,provider_id,model,origin,state,cost_upper_cny,usage,error_code,created_at
                from workflow.model_calls where run_id=$1::uuid order by generation''',run_id)
            results=await c.fetch('''select r.result_id,r.generation,r.kind,r.metadata,r.metadata_hash,r.result_hash,p.state as projection_state
                from workflow.research_results r join core.analytics_projections p using(projection_id)
                where r.run_id=$1::uuid order by r.generation,r.created_at''',run_id)
            reports=[]
            for row in results:
                metadata=decoded(row['metadata'])
                if canonical_hash(metadata)!=row['metadata_hash']:raise WorkflowConflict('Research manifest integrity check failed')
                reports.append({**{key:row[key] for key in ('result_id','generation','kind','result_hash','projection_state')},
                    'summary':{key:value for key,value in metadata.items() if key in SUMMARY_FIELDS}})
            data=await c.fetchrow('''select d.delivery_id,d.state,d.reason,d.manifest_hash,p.state as projection_state
                from workflow.data_requirements q join market.range_deliveries d on d.delivery_id=q.range_delivery_id
                left join core.analytics_projections p using(projection_id) where q.run_id=$1::uuid''',run_id)
            paper=await c.fetchrow('''select b.binding_id,b.account_id,b.state,b.effective_from,
                coalesce(b.body->>'clock_evidence','WALL_CLOCK_ONLY') as clock_evidence,a.available_cash,a.reserved_cash,
                (select count(*) from workflow.paper_sessions where binding_id=b.binding_id) as recorded_sessions,
                (select count(*) from trading.order_intents i join trading.orders o using(order_intent_id) where i.account_id=b.account_id) as orders,
                (select count(*) from trading.order_intents i join trading.orders o using(order_intent_id)
                    join trading.fills f using(order_id) where i.account_id=b.account_id) as fills
                from workflow.paper_bindings b join trading.account_balances a on a.account_id=b.account_id and a.currency='CNY'
                where b.run_id=$1::uuid''',run_id)
            edges=await c.fetch('''select parent_run_id,child_run_id,created_at from workflow.runtime_successors
                where parent_run_id=$1::uuid or child_run_id=$1::uuid''',run_id)
            future=await c.fetchrow('''select spec_hash,range_delivery_id,snapshot_id,manifest_hash from workflow.future_inputs where run_id=$1::uuid''',run_id)
            now=await c.fetchval('select clock_timestamp()')
        from platforms.workflow_hub.application.paper_versions import PaperVersions
        return {'observed_at':now,'budget':dict(budget) if budget else None,
            'billing_status':'ESTIMATED_UPPER_BOUND_NOT_PROVIDER_INVOICE',
            'model_calls':[{**dict(row),'usage':{key:value for key,value in (decoded(row['usage']) or {}).items()
                if key in {'prompt_tokens','completion_tokens','total_tokens'} and isinstance(value,int)}} for row in calls],
            'reports':reports,'range_delivery':dict(data) if data else None,'paper':dict(paper) if paper else None,
            'paper_balance_status':'OBSERVED_PG_BALANCE_NOT_A_NEW_RECONCILIATION',
            'successors':[dict(row) for row in edges],'future_input':dict(future) if future else None,
            'version':await PaperVersions(self.repository).get(run_id)}
