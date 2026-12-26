"""One immutable monetary authority shared by a bounded set of research activities."""
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.adapters.repository import WorkflowConflict


async def budget_for(connection,run_id,*,lock=False):
    return await connection.fetchrow('''select g.*,p.max_runs,p.max_model_requests,p.max_backtests,m.sequence as campaign_sequence
        from workflow.campaign_members m join workflow.model_grants g using(grant_id)
        join workflow.model_campaigns p using(grant_id) where m.run_id=$1::uuid'''+(' for update of g' if lock else ''),run_id)


async def model_request_count(connection,grant_id):
    count=await connection.fetchval('select count(*) from workflow.model_calls where grant_id=$1',grant_id)
    if await connection.fetchval("select to_regclass('pa.model_calls') is not null"):
        count+=await connection.fetchval('select count(*) from pa.model_calls where grant_id=$1',grant_id)
    return count


async def billing_overrun(connection, grant_id):
    """Do not admit more calls if a provider exceeded the frozen estimate."""
    if await connection.fetchval("""select exists(select 1 from workflow.model_calls
            where grant_id=$1 and error_code='MODEL_USAGE_OVER_RESERVATION')""", grant_id):
        return True
    if await connection.fetchval("select to_regclass('pa.model_calls') is not null"):
        return await connection.fetchval("""select exists(select 1 from pa.model_calls
            where grant_id=$1 and error_code='PA_USAGE_OVER_RESERVATION')""", grant_id)
    return False


async def activity_count(connection,grant_id):
    count=await connection.fetchval('select count(*) from workflow.campaign_members where grant_id=$1',grant_id)
    if await connection.fetchval("select to_regclass('pa.model_authorizations') is not null"):
        count+=await connection.fetchval('select count(*) from pa.model_authorizations where grant_id=$1',grant_id)
    return count


class CampaignBudget:
    def __init__(self,repository):self.repository=repository

    async def link_acceptance(self,root_run_id,run_id,authority_key):
        """Operator-only technical acceptance; no HTTP entry point or new grant."""
        async with (await self.repository.pool()).acquire() as c,c.transaction():
            budget=await budget_for(c,root_run_id,lock=True)
            if budget is None or str(budget['run_id'])!=root_run_id or budget['authority_key']!=authority_key:
                raise WorkflowConflict('Existing root model authority is required')
            evidence=canonical_hash({'purpose':'TECHNICAL_ACCEPTANCE','root_run_id':root_run_id,'run_id':run_id,'grant_id':str(budget['grant_id'])})
            result=await self.link_in(c,budget['grant_id'],root_run_id,run_id,'TECHNICAL_ACCEPTANCE',evidence)
        run=await self.repository.get_run(run_id)
        if run and run['state']=='WAITING' and run['stage']=='FACTOR_SEARCH' and run['reason']=='MODEL_BUDGET_REQUIRED':
            await self.repository.control(run_id,'resume',expected_wait=(run['generation'],'FACTOR_SEARCH'))
        return result

    @staticmethod
    async def link_in(c,grant_id,parent_run_id,run_id,purpose,evidence_hash,feedback_result_id=None):
        if purpose not in {'TECHNICAL_ACCEPTANCE','RUNTIME_FEEDBACK'}:raise WorkflowConflict('Unsupported campaign membership purpose')
        campaign=await c.fetchrow('select * from workflow.model_campaigns where grant_id=$1 for update',grant_id)
        parent=await c.fetchrow('select * from workflow.campaign_members where run_id=$1::uuid',parent_run_id)
        if campaign is None or parent is None or parent['grant_id']!=grant_id:raise WorkflowConflict('Campaign parent is missing')
        previous=await c.fetchrow('select * from workflow.campaign_members where run_id=$1::uuid',run_id)
        if previous:
            if (previous['grant_id']!=grant_id or str(previous['parent_run_id'])!=parent_run_id or previous['purpose']!=purpose
                    or previous['evidence_hash']!=evidence_hash or str(previous['feedback_result_id'])!=str(feedback_result_id)):
                raise WorkflowConflict('Campaign membership cannot be reassigned')
            return dict(previous)
        if purpose=='RUNTIME_FEEDBACK':
            # A10 supplies a verified runtime projection; recheck immutable PG identity.
            from platforms.shared.adapters.postgres.dispatch_repository import decoded
            result=await c.fetchrow('select * from workflow.research_results where result_id=$1::uuid and run_id=$2::uuid',feedback_result_id,parent_run_id)
            metadata=decoded(result['metadata']) if result else None
            ready=await c.fetchval("select state='READY' from core.analytics_projections where projection_id=$1",result['projection_id']) if result else False
            current=await c.fetchrow('select stage,state from workflow.runs where run_id=$1::uuid',parent_run_id)
            if (result is None or result['kind']!='PAPER_RUNTIME' or result['result_hash']!=evidence_hash
                    or not ready or current['stage']!='RECONCILIATION' or current['state'] not in {'RUNNING','PAUSED'}
                    or canonical_hash(metadata)!=result['metadata_hash'] or metadata.get('reconciled') is not True
                    or metadata.get('scope')!='OWNED_SYNTHETIC_PAPER_RUNTIME' or metadata.get('feedback_allowed') is not True
                    or metadata.get('clock_evidence')!='WALL_CLOCK_ONLY' or metadata.get('actual_session_count',0)<3
                    or metadata.get('feedback_scope')!='RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT'
                    or metadata.get('real_alpha_qualified') is not False or metadata.get('live_qualified') is not False):
                raise WorkflowConflict('Reconciled actual runtime evidence is required')
        sequence=await c.fetchval('select coalesce(max(sequence),-1)+1 from workflow.campaign_members where grant_id=$1',grant_id)
        if sequence>=campaign['max_runs'] or await activity_count(c,grant_id)>=campaign['max_runs']:
            raise WorkflowConflict('Campaign activity limit exhausted')
        try:
            row=await c.fetchrow('''insert into workflow.campaign_members(run_id,grant_id,parent_run_id,sequence,purpose,evidence_hash,feedback_result_id)
                values($1::uuid,$2,$3::uuid,$4,$5,$6,$7::uuid) returning *''',run_id,grant_id,parent_run_id,sequence,purpose,evidence_hash,feedback_result_id)
        except Exception as error:
            if type(error).__name__=='UniqueViolationError':raise WorkflowConflict('A successor with this campaign purpose already exists') from None
            raise
        return dict(row)
