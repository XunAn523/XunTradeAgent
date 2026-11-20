"""Shared A/B financial admission over actual PG; all HTTP is an explicit substitute."""
from decimal import Decimal
import pytest
from platforms.workflow_hub.application.model_proposals import ProposalService
from platforms.workflow_hub.application.pa_model_budget import PAModelBudget
from platforms.workflow_hub.application.campaign_budget import model_request_count
from tests.workflow_support import FixtureProposalProvider
from tests.integration.test_pa_plan_authority import pa_case
from tests.integration.test_quant_workflow_repository import grant
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.application.evidence import WorkflowEvidence
from platforms.workflow_hub.domain.model_proposals import PRICE_POLICY

PAYLOAD={'model':'deepseek-flash','max_tokens':2048,'thinking':{'type':'disabled'},'messages':[{'role':'user','content':'CONTROLLED_NO_NETWORK'}]}

class Transport:
    origin='DETERMINISTIC_FIXTURE'
    calls=0
    failure=False
    unknown_usage=False
    async def complete(self,payload,progress):
        self.calls+=1
        if self.failure:raise TimeoutError('CONTROLLED_UNKNOWN_BILLING')
        return {'usage':{} if self.unknown_usage else {'prompt_tokens':100,'completion_tokens':200}},'{"controlled":true}'

async def setup(f,amount=10):
    run,_=await f.create();await f.pool.execute("update pa.runs set state='ANALYZING' where run_id=$1::uuid",run)
    model=ProposalService(f.repo,None,FixtureProposalProvider());await model.authorize(f.run['run_id'],'USER_SAME_CUMULATIVE_BUDGET',amount)
    service=PAModelBudget(f.pa.database_url)
    authority=await service.authorize(run,f.run['run_id'],'USER_SAME_CUMULATIVE_BUDGET','controlled-fixture')
    return run,service,authority,await grant(f.repo,f.run['run_id'])

async def test_b_two_stage_requests_share_a_grant_and_replay_without_network(pa_case):
    f=pa_case;run,budget,identifier,lease=await setup(f);transport=Transport()
    try:
        for stage in ('DIAGNOSIS','DECISION'):
            first=await budget.complete(run,stage,lease,transport,PAYLOAD)
            assert first==await budget.complete(run,stage,lease,transport,PAYLOAD)
        row=await f.pool.fetchrow('select * from workflow.model_grants')
        assert transport.calls==2 and row['committed_cny']==Decimal('.0036') and row['reserved_cny']==0
        assert await model_request_count(f.pool,row['grant_id'])==2
        assert await f.pool.fetchval('select count(*) from workflow.model_grants')==1
        evidence=await WorkflowEvidence(f.repo).get(f.run['run_id'])
        assert evidence['budget']['activities']==2 and evidence['budget']['pa_activities']==1
        assert evidence['budget']['model_calls']==evidence['budget']['pa_model_calls']==2
        assert await budget.authorize(run,f.run['run_id'],'USER_SAME_CUMULATIVE_BUDGET','controlled-fixture')==identifier
        assert await ProposalService(f.repo,None,FixtureProposalProvider()).authorize(f.run['run_id'],'ANOTHER_AUTHORITY',10)==identifier
        assert await f.pool.fetchval('select count(*) from workflow.model_grants')==1
    finally:await budget.close()

async def test_pa_authorizations_consume_the_same_activity_limit(pa_case):
    f=pa_case;run,budget,identifier,lease=await setup(f)
    try:
        another,_=await f.create();await budget.authorize(another,f.run['run_id'],'USER_SAME_CUMULATIVE_BUDGET','controlled-fixture')
        last,_=await f.create()
        with pytest.raises(ValueError,match='ACTIVITY_LIMIT'):await budget.authorize(last,f.run['run_id'],'USER_SAME_CUMULATIVE_BUDGET','controlled-fixture')
        assert await f.pool.fetchval('select count(*) from pa.model_authorizations')==2
        assert await f.pool.fetchval('select authorized_cny from workflow.model_grants')==10
    finally:await budget.close()

@pytest.mark.parametrize('kind',['transport','usage','interrupted'])
async def test_unknown_b_request_keeps_reservation_and_never_pays_again(pa_case,kind):
    f=pa_case;run,budget,identifier,lease=await setup(f,amount=3);transport=Transport()
    transport.failure=kind=='transport';transport.unknown_usage=kind=='usage'
    try:
        if kind=='interrupted':
            # Explicit durable admission left by a controlled killed worker.
            async with f.pool.acquire() as c,c.transaction():
                await c.execute('update workflow.model_grants set reserved_cny=2.02 where grant_id=$1::uuid',identifier)
                await c.execute('''insert into pa.model_calls(call_id,run_id,grant_id,stage,request_hash,origin,price_policy,state,reservation_cny)
                    values($1::uuid,$2::uuid,$3::uuid,'DIAGNOSIS',$4,'DETERMINISTIC_FIXTURE',$5::jsonb,'IN_FLIGHT',2.02)''',new_uuid7(),run,identifier,canonical_hash(PAYLOAD),__import__('json').dumps(PRICE_POLICY))
        with pytest.raises((ValueError,TimeoutError)):await budget.complete(run,'DIAGNOSIS',lease,transport,PAYLOAD)
        with pytest.raises(ValueError,match='UNKNOWN_NO_RETRY'):await budget.complete(run,'DIAGNOSIS',lease,transport,PAYLOAD)
        with pytest.raises(ValueError,match='EXHAUSTED'):await budget.complete(run,'DECISION',lease,transport,PAYLOAD)
        row=await f.pool.fetchrow('select reserved_cny,committed_cny from workflow.model_grants')
        assert row['reserved_cny']==Decimal('2.02') and row['committed_cny']==0 and transport.calls==(0 if kind=='interrupted' else 1)
        assert await f.pool.fetchval('select state from pa.model_calls')=='UNKNOWN'
    finally:await budget.close()
