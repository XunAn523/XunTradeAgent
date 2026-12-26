"""Actual PG budget accounting; fixture providers never contact a paid service."""
import asyncio
from decimal import Decimal
import json

import pytest
import pytest_asyncio

from platforms.workflow_hub.application.campaign_budget import CampaignBudget,budget_for
from platforms.workflow_hub.application.model_proposals import ProposalService
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import Stage,WorkflowRequest
from platforms.workflow_hub.domain.model_proposals import PRICE_POLICY
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from tests.workflow_support import synthetic_study,FixtureProposalProvider
from tests.integration.test_quant_workflow_repository import grant


@pytest_asyncio.fixture
async def campaign(fresh_database_url,tmp_path):
    root=await synthetic_study(fresh_database_url,tmp_path/'root',key='campaign-root')
    child=await synthetic_study(fresh_database_url,tmp_path/'child',key='campaign-acceptance')
    for f in (root,child):
        f.provider=FixtureProposalProvider();f.service=ProposalService(f.repo,f.snapshots,f.provider)
    try:yield root,child,CampaignBudget(root.repo)
    finally:
        for f in (root,child):await f.repo.close();await f.snapshots.close()


async def reserve(f):
    current=await grant(f.repo,f.run['run_id'])
    await WorkflowWorker(f.repo,{Stage.FACTOR_SEARCH:f.service.stage}).execute(current)
    await f.repo.finish(str(current['dispatch_id']),str(current['lease_token']),completed=True)
    return await f.service.get(f.run['run_id'],0)


async def execute(f,call):
    current=await f.repo.claim(str(call['dispatch_id']),'model-proposal','campaign-fixture')
    assert current
    await f.service.execute(current)
    await f.repo.finish(str(current['dispatch_id']),str(current['lease_token']),completed=True)


async def test_acceptance_inherits_one_grant_and_shared_actual_usage(campaign):
    root,child,service=campaign;pool=await root.repo.pool()
    identifier=await root.service.authorize(root.run['run_id'],'SAME_USER_TEN_CNY',10)
    member=await service.link_acceptance(root.run['run_id'],child.run['run_id'],'SAME_USER_TEN_CNY')
    repeated=await service.link_acceptance(root.run['run_id'],child.run['run_id'],'SAME_USER_TEN_CNY')
    assert member==repeated and str(member['grant_id'])==identifier
    with pytest.raises(ValueError,match='reset'):await child.service.authorize(child.run['run_id'],'ANOTHER_TEN_WOULD_RESET',10)
    calls=await asyncio.gather(reserve(root),reserve(child))
    assert all(str(row['grant_id'])==identifier for row in calls)
    assert await pool.fetchval('select reserved_cny from workflow.model_grants')==sum(row['reservation_cny'] for row in calls)<Decimal('0.10')
    await asyncio.gather(*(execute(f,call) for f,call in zip((root,child),calls)))
    row=await pool.fetchrow('select * from workflow.model_grants')
    assert row['committed_cny']==Decimal('.0036') and row['reserved_cny']==0 and row['authorized_cny']==10
    assert await pool.fetchval('select count(*) from workflow.model_grants')==1
    with pytest.raises(Exception,match='immutable'):await pool.execute('delete from workflow.campaign_members where run_id=$1::uuid',child.run['run_id'])


async def test_concurrent_activities_cannot_spend_unknown_reserved_money(campaign):
    root,child,service=campaign;pool=await root.repo.pool()
    await root.service.authorize(root.run['run_id'],'SHARED_FIVE_FEN',Decimal('0.05'))
    await service.link_acceptance(root.run['run_id'],child.run['run_id'],'SHARED_FIVE_FEN')
    calls=await asyncio.gather(reserve(root),reserve(child))
    assert sum(row is not None for row in calls)==1
    winner=0 if calls[0] else 1;f=(root,child)[winner];other=(root,child)[1-winner]
    async def disconnected(prompt):f.provider.calls+=1;raise TimeoutError('controlled unknown billing')
    f.provider.generate=disconnected
    await execute(f,calls[winner])
    assert (await f.service.get(f.run['run_id'],0))['state']=='UNKNOWN'
    await other.repo.control(other.run['run_id'],'resume')
    assert await reserve(other) is None
    assert await pool.fetchval('select reserved_cny from workflow.model_grants')==calls[winner]['reservation_cny']
    assert await pool.fetchval('select committed_cny from workflow.model_grants')==0
    assert f.provider.calls==1 and other.provider.calls==0


async def test_historical_request_limit_is_shared_across_members(campaign):
    root,child,service=campaign;pool=await root.repo.pool()
    identifier=await root.service.authorize(root.run['run_id'],'REQUEST_COUNT_EIGHT',10)
    await service.link_acceptance(root.run['run_id'],child.run['run_id'],'REQUEST_COUNT_EIGHT')
    # Explicit cancelled-request counter prerequisites; these are not physical API receipts.
    for index in range(8):
        prompt={'fixture':'CONTROLLED_CANCELLED_REQUEST_COUNT_ONLY','index':index}
        await pool.execute('''insert into workflow.model_calls(call_id,run_id,grant_id,generation,provider_id,model,configuration_hash,
            price_policy,prompt,prompt_hash,origin,state,reservation_cny,cost_upper_cny)
            values($1::uuid,$2::uuid,$3::uuid,$4,'controlled-fixture','fixture-model',$5,$6::jsonb,$7::jsonb,$8,'DETERMINISTIC_FIXTURE','CANCELLED',2.02,0)''',
            new_uuid7(),root.run['run_id'],identifier,100+index,'f'*64,json.dumps(PRICE_POLICY),json.dumps(prompt),canonical_hash(prompt))
    assert await reserve(child) is None
    assert (await child.repo.get_run(child.run['run_id']))['reason']=='MODEL_BUDGET_EXHAUSTED'
    assert child.provider.calls==0 and await pool.fetchval('select count(*) from workflow.model_calls')==8


async def test_membership_is_finite_and_wrong_authority_cannot_join(campaign):
    root,child,service=campaign;pool=await root.repo.pool()
    identifier=await root.service.authorize(root.run['run_id'],'FINITE_CAMPAIGN',10)
    with pytest.raises(ValueError,match='authority'):await service.link_acceptance(root.run['run_id'],child.run['run_id'],'wrong-authority')
    await service.link_acceptance(root.run['run_id'],child.run['run_id'],'FINITE_CAMPAIGN')
    third=await root.repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519'),'third-technical-activity')
    fourth=await root.repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519'),'fourth-over-budget-activity')
    async with pool.acquire() as c,c.transaction():
        budget=await budget_for(c,root.run['run_id'])
        await service.link_in(c,budget['grant_id'],child.run['run_id'],third['run_id'],'TECHNICAL_ACCEPTANCE','a'*64)
    async with pool.acquire() as c:
        with pytest.raises(ValueError,match='limit'):
            async with c.transaction():await service.link_in(c,budget['grant_id'],third['run_id'],fourth['run_id'],'TECHNICAL_ACCEPTANCE','b'*64)
    assert await pool.fetchval('select count(*) from workflow.campaign_members')==3
    assert await pool.fetchval('select count(*) from workflow.model_grants')==1


async def test_controlled_or_unprojected_runtime_cannot_authorize_successor(campaign):
    root,child,service=campaign;pool=await root.repo.pool()
    identifier=await root.service.authorize(root.run['run_id'],'RUNTIME_EVIDENCE_GUARD',10)
    projection,result=new_uuid7(),new_uuid7()
    metadata={'scope':'OWNED_SYNTHETIC_PAPER_RUNTIME','clock_evidence':'CONTROLLED_HISTORICAL_FIXTURE','actual_session_count':0,
        'reconciled':True,'feedback_allowed':True,'feedback_scope':'RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT','live_qualified':False,'real_alpha_qualified':False}
    checksum=canonical_hash({**metadata,'series':{}})
    await pool.execute("insert into core.analytics_projections(projection_id,tenant_id,kind,aggregate_id,source_identity,source_ref,state) values($1::uuid,$2::uuid,'controlled-runtime-counter',$3,$4,'{}','READY')",projection,LOCAL_TENANT_ID,result,checksum)
    await pool.execute('''insert into workflow.research_results(result_id,run_id,generation,kind,metadata,metadata_hash,result_hash,projection_id)
        values($1::uuid,$2::uuid,0,'PAPER_RUNTIME',$3::jsonb,$4,$5,$6::uuid)''',result,root.run['run_id'],json.dumps(metadata),canonical_hash(metadata),checksum,projection)
    await pool.execute("update workflow.runs set stage='RECONCILIATION',state='RUNNING' where run_id=$1::uuid",root.run['run_id'])
    async with pool.acquire() as c:
        budget=await budget_for(c,root.run['run_id'])
        with pytest.raises(ValueError,match='actual runtime'):
            async with c.transaction():await service.link_in(c,budget['grant_id'],root.run['run_id'],child.run['run_id'],'RUNTIME_FEEDBACK',checksum,result)
    assert await pool.fetchval('select count(*) from workflow.campaign_members')==1


async def test_database_rejects_a_call_charged_to_another_campaign(campaign):
    root,child,service=campaign;pool=await root.repo.pool()
    identifier=await root.service.authorize(root.run['run_id'],'ROOT_OPERATOR_FIXTURE',10)
    await child.service.authorize(child.run['run_id'],'SEPARATE_OPERATOR_FIXTURE',10)
    prompt={'fixture':'CONTROLLED_CROSS_AUTHORITY_REJECTION_NOT_PAID'}
    with pytest.raises(Exception,match='lacks campaign authority'):
        await pool.execute('''insert into workflow.model_calls(call_id,run_id,grant_id,generation,provider_id,model,configuration_hash,
            price_policy,prompt,prompt_hash,origin,state,reservation_cny,cost_upper_cny)
            values($1::uuid,$2::uuid,$3::uuid,0,'controlled-fixture','fixture-model',$4,$5::jsonb,$6::jsonb,$7,'DETERMINISTIC_FIXTURE','CANCELLED',2.02,0)''',
            new_uuid7(),child.run['run_id'],identifier,'f'*64,json.dumps(PRICE_POLICY),json.dumps(prompt),canonical_hash(prompt))
    assert await pool.fetchval('select count(*) from workflow.model_calls')==0


async def test_inherited_authority_wakes_only_missing_budget_without_reset(campaign):
    root,child,service=campaign
    await root.service.authorize(root.run['run_id'],'WAKE_EXISTING_AUTHORITY',10)
    assert await reserve(child) is None
    waiting=await child.repo.get_run(child.run['run_id'])
    assert waiting['reason']=='MODEL_BUDGET_REQUIRED' and waiting['stage_attempts']>=3
    await service.link_acceptance(root.run['run_id'],child.run['run_id'],'WAKE_EXISTING_AUTHORITY')
    awake=await child.repo.get_run(child.run['run_id'])
    assert awake['state']=='QUEUED' and awake['stage_attempts']==waiting['stage_attempts']
    assert await reserve(child)
    assert child.provider.calls==0
