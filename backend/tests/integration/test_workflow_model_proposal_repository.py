from decimal import Decimal
import asyncio

import pytest

from platforms.workflow_hub.application.model_proposals import ProposalService
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.domain.contracts import Stage
from tests.integration.test_quant_workflow_repository import grant
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.workflow_support import synthetic_study,FixtureProposalProvider


@pytest.fixture
async def model_study(fresh_database_url,tmp_path):
    fixture=await synthetic_study(fresh_database_url,tmp_path/'model-input')
    fixture.provider=FixtureProposalProvider()
    fixture.service=ProposalService(fixture.repo,fixture.snapshots,fixture.provider)
    try:yield fixture
    finally:await fixture.repo.close();await fixture.snapshots.close()


async def queue(fixture,amount=10):
    repo,run,service=fixture.repo,fixture.run,fixture.service
    await service.authorize(run['run_id'],'USER_TECHNICAL_TEST_BUDGET',amount)
    current=await grant(repo,run['run_id'])
    await WorkflowWorker(repo,{Stage.FACTOR_SEARCH:service.stage}).execute(current)
    await repo.finish(str(current['dispatch_id']),str(current['lease_token']),completed=True)
    return await service.get(run['run_id'],0)


async def claim(fixture,call):
    return await fixture.repo.claim(str(call['dispatch_id']),'model-proposal','test-model-worker')


async def test_real_kafka_model_task_is_once_only_and_resumes_parent(dispatch_environment,model_study):
    f=model_study;call=await queue(f)
    assert call['state']=='QUEUED' and f.provider.calls==0
    assert (await f.repo.get_run(f.run['run_id']))['state']=='WAITING'
    original=f.provider.generate
    async def checked(prompt):
        assert (await f.service.get(f.run['run_id'],0))['state']=='IN_FLIGHT'
        assert prompt['scope']=='TRAIN_ONLY' and prompt['holdout_values']=='NOT_PROVIDED'
        return await original(prompt)
    f.provider.generate=checked
    worker,record=await kafka_delivery(dispatch_environment,'model-proposal',str(call['dispatch_id']),f.service.execute)
    try:
        await worker.process(record)
        assert f.provider.calls==1
        saved=await f.service.get(f.run['run_id'],0)
        assert saved['state']=='SUCCEEDED' and saved['origin']=='DETERMINISTIC_FIXTURE'
        assert saved['cost_upper_cny']==Decimal('.0018')
        budget=await (await f.repo.pool()).fetchrow('select * from workflow.model_grants')
        assert budget['reserved_cny']==0 and budget['committed_cny']==Decimal('.0018')
        assert (await f.repo.get_run(f.run['run_id']))['state']=='QUEUED'
        resumed=await grant(f.repo,f.run['run_id'])
        # Honour server eligibility if the lab clock has just crossed a boundary.
        for _ in range(20):
            if resumed is not None:break
            await asyncio.sleep(.05)
            resumed=await grant(f.repo,f.run['run_id'])
        assert resumed is not None,[(s['stage'],s['state'],await f.repo.get(s['dispatch_id'])) for s in await f.repo.steps(f.run['run_id'])]
        # A04 owns generation only. A05 now requires separately verified role output.
        assert (await f.repo.get_run(f.run['run_id']))['stage']=='FACTOR_SEARCH'
        with pytest.raises(Exception,match='immutable'):
            await (await f.repo.pool()).execute("update workflow.model_calls set response='{}' where call_id=$1::uuid",saved['call_id'])
    finally:await worker.repository.close()


async def test_unknown_request_keeps_reservation_and_is_never_retried(model_study):
    f=model_study;call=await queue(f)
    async def disconnected(prompt):f.provider.calls+=1;raise TimeoutError('private transport detail')
    f.provider.generate=disconnected
    current=await claim(f,call)
    assert await f.service.execute(current)
    assert await f.service.execute(current)
    assert f.provider.calls==1
    saved=await f.service.get(f.run['run_id'],0)
    assert saved['state']=='UNKNOWN' and saved['error_code']=='MODEL_RESULT_UNKNOWN'
    assert saved['response'] is None and saved['cost_upper_cny'] is None
    budget=await (await f.repo.pool()).fetchrow('select * from workflow.model_grants')
    assert budget['reserved_cny']==call['reservation_cny'] and budget['committed_cny']==0


async def test_abandoned_inflight_becomes_unknown_without_network(model_study):
    f=model_study;call=await queue(f);current=await claim(f,call)
    assert (await f.service._claim(current))[1]
    assert await f.service.execute(current)
    assert f.provider.calls==0 and (await f.service.get(f.run['run_id'],0))['state']=='UNKNOWN'


async def test_cancelled_queued_call_releases_only_unused_reservation(model_study):
    f=model_study;call=await queue(f)
    await f.repo.control(f.run['run_id'],'cancel')
    assert await f.service.execute(await claim(f,call))
    assert f.provider.calls==0 and (await f.service.get(f.run['run_id'],0))['state']=='CANCELLED'
    assert await (await f.repo.pool()).fetchval('select reserved_cny from workflow.model_grants')==0


async def test_budget_cannot_reset_or_oversubscribe(model_study):
    f=model_study;await queue(f,amount=Decimal('0.01'))
    assert await f.service.get(f.run['run_id'],0) is None
    assert f.provider.calls==0
    await f.service.authorize(f.run['run_id'],'USER_TECHNICAL_TEST_BUDGET',Decimal('0.01'))
    with pytest.raises(ValueError,match='reset'):
        await f.service.authorize(f.run['run_id'],'USER_TECHNICAL_TEST_BUDGET',10)
    assert await (await f.repo.pool()).fetchval('select reserved_cny from workflow.model_grants')==0


async def test_invalid_response_is_audited_without_duplicate_call(model_study):
    f=model_study;call=await queue(f)
    async def invalid(prompt):f.provider.calls+=1;return {'usage':{'prompt_tokens':10,'completion_tokens':20}},{'proposals':[]}
    f.provider.generate=invalid
    current=await claim(f,call)
    await f.service.execute(current);await f.service.execute(current)
    saved=await f.service.get(f.run['run_id'],0)
    assert f.provider.calls==1 and saved['state']=='INVALID' and saved['response']=={'proposals':[]}


async def test_paused_parent_defers_network_and_resumes_same_reserved_call(model_study):
    f=model_study;call=await queue(f);current=await claim(f,call)
    await f.repo.control(f.run['run_id'],'pause')
    assert not await f.service.execute(current) and f.provider.calls==0
    assert (await f.service.get(f.run['run_id'],0))['state']=='QUEUED'
    await f.repo.control(f.run['run_id'],'resume')
    parent=await grant(f.repo,f.run['run_id'])
    await f.repo.begin(parent)
    assert not await f.service.execute(current)  # local wake-up waits for parent receipt
    assert f.provider.calls==1
    assert not await f.service.execute(current) and f.provider.calls==1


async def test_http_failure_keeps_uncertain_billing_and_error_is_redacted(model_study):
    from platforms.agent_trading_hub.adapters.llm.http_transport import ModelHttpResponseError
    f=model_study;call=await queue(f)
    async def rejected(prompt):f.provider.calls+=1;raise ModelHttpResponseError(401,'private response excluded')
    f.provider.generate=rejected
    await f.service.execute(await claim(f,call))
    saved=await f.service.get(f.run['run_id'],0)
    assert saved['state']=='REJECTED' and saved['error_code']=='HTTP_401'
    assert await (await f.repo.pool()).fetchval('select reserved_cny from workflow.model_grants')==call['reservation_cny']


async def test_revocation_between_queue_and_call_prevents_paid_request(model_study):
    f=model_study;call=await queue(f)
    await (await f.repo.pool()).execute("update market.data_profiles set allow_research=false where provider_id='parquet_replay'")
    await f.service.execute(await claim(f,call))
    saved=await f.service.get(f.run['run_id'],0)
    assert saved['state']=='REJECTED' and saved['error_code']=='CURRENT_DATA_USE_DENIED' and f.provider.calls==0
    assert await (await f.repo.pool()).fetchval('select reserved_cny from workflow.model_grants')==0


async def test_exhausted_parent_cannot_make_an_already_queued_paid_request(model_study):
    f=model_study;call=await queue(f)
    await (await f.repo.pool()).execute("update workflow.runs set state='BUDGET_EXHAUSTED' where run_id=$1::uuid",f.run['run_id'])
    await f.service.execute(await claim(f,call))
    assert (await f.service.get(f.run['run_id'],0))['state']=='CANCELLED' and f.provider.calls==0
    assert await (await f.repo.pool()).fetchval('select reserved_cny from workflow.model_grants')==0


async def test_small_grant_records_dynamic_quote_and_no_round_up_of_authority(model_study):
    from platforms.shared.adapters.postgres.dispatch_repository import decoded
    from platforms.workflow_hub.domain.model_proposals import proposal_payload,request_reservation
    f=model_study
    with pytest.raises(ValueError,match='decimal'):
        await f.service.authorize(f.run['run_id'],'USER_TECHNICAL_TEST_BUDGET','0.099999999')
    call=await queue(f,amount=Decimal('0.99854'))
    estimate=request_reservation(proposal_payload(decoded(call['prompt'])))
    assert call['reservation_cny']==estimate.amount<Decimal('0.05')
    assert decoded(call['price_policy'])==estimate.policy
    await f.service.execute(await claim(f,call))
    assert (await f.service.get(f.run['run_id'],0))['state']=='SUCCEEDED'


@pytest.mark.parametrize('usage,code',[({},'MODEL_USAGE_NOT_EXPOSED'),
                                      ({'prompt_tokens':990000,'completion_tokens':2},'MODEL_USAGE_OVER_RESERVATION')])
async def test_unverified_usage_never_releases_money_or_accepts_output(model_study,usage,code):
    f=model_study;call=await queue(f,amount=1)
    original=f.provider.generate
    async def generate(prompt):
        _,response=await original(prompt)
        return {'usage':usage},response
    f.provider.generate=generate
    current=await claim(f,call)
    await f.service.execute(current)
    await f.service.execute(current)
    saved=await f.service.get(f.run['run_id'],0)
    assert saved['state']=='UNKNOWN' and saved['error_code']==code and f.provider.calls==1
    assert saved['cost_upper_cny'] is None
    assert await (await f.repo.pool()).fetchval('select reserved_cny from workflow.model_grants')==call['reservation_cny']
