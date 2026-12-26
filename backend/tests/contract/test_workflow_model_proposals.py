from decimal import Decimal

import pytest
from pydantic import ValidationError

from platforms.workflow_hub.domain.model_proposals import (PA_MAX_REQUEST_BYTES, ProposalBatch, proposal_ceiling,
    proposal_payload, request_reservation, usage_upper)


def test_reservation_uses_complete_utf8_payload_and_peak_prices():
    small=proposal_payload({'scope':'TEST','price':'10'})
    estimate=request_reservation(small)
    receipt=estimate.policy['reservation']
    assert request_reservation(proposal_payload({'price':'10','scope':'TEST'}))==estimate
    assert estimate.amount==usage_upper({'prompt_tokens':receipt['request_bytes']+8192,'completion_tokens':2048})
    assert Decimal('0.03')<estimate.amount<proposal_ceiling()<Decimal('0.07')
    long=proposal_payload({'scope':'TEST','price':'10'+'\u884c'*1000})
    assert request_reservation(long).amount-estimate.amount==Decimal('0.006')
    assert request_reservation({**small,'max_tokens':1024}).amount<estimate.amount
    assert usage_upper({'prompt_tokens':100,'completion_tokens':200})==Decimal('.0018')
    assert usage_upper({'prompt_tokens':1000000,'completion_tokens':2048})==Decimal('2.016384')


@pytest.mark.parametrize('update', [
    {'max_tokens':True}, {'max_tokens':0}, {'max_tokens':2049}, {'model':'unreviewed'},
    {'thinking':{'type':'enabled'}}, {'n':2}, {'tools':[]}, {'messages':[]},
    {'messages':[{'role':'user','content':[{'image_url':'redacted'}]}]},
])
def test_reservation_rejects_unpriced_requests(update):
    with pytest.raises(ValueError,match='MODEL_REQUEST_POLICY'):
        request_reservation(proposal_payload({}) | update)


def test_byte_ceiling_distinguishes_a_and_pa():
    payload=proposal_payload({'data':'x'*16000})
    with pytest.raises(ValueError,match='INPUT_BYTE'):
        request_reservation(payload)
    assert request_reservation(payload,max_bytes=PA_MAX_REQUEST_BYTES).amount>proposal_ceiling()
    with pytest.raises(ValueError,match='INPUT_BYTE'):
        request_reservation(proposal_payload({'data':'x'*512000}),max_bytes=PA_MAX_REQUEST_BYTES)


@pytest.mark.parametrize('usage',[None,{}, {'prompt_tokens':True,'completion_tokens':1},
    {'prompt_tokens':1,'completion_tokens':2049},{'prompt_tokens':-1,'completion_tokens':0}])
def test_unknown_or_out_of_contract_usage_is_not_zero_cost(usage):
    assert usage_upper(usage) is None


def test_model_response_requires_bounded_complete_role_coverage():
    proposal={'role':'ENTRY','name':'test','hypothesis':'test','formula':'ctx.close(0)'}
    with pytest.raises(ValidationError):ProposalBatch(proposals=[proposal]*4)
    with pytest.raises(ValidationError):ProposalBatch(proposals=[{**proposal,'role':role} for role in ['ENTRY','EXIT','TAKE_PROFIT','STOP_LOSS']],approved=True)


@pytest.mark.asyncio
async def test_provider_is_bounded_and_preserves_usage_of_invalid_json(monkeypatch):
    from platforms.workflow_hub.adapters.model_provider import ProposalProvider
    for key,value in {'XUNTRADE_LOAD_LOCAL_CONFIG':'0','AGENT_LLM_ACTIVE_PROVIDER':'controlled',
        'AGENT_LLM_PROVIDERS_JSON':'','AGENT_LLM_BASE_URL':'https://api.deepseek.com',
        'AGENT_LLM_MODEL':'deepseek-flash','AGENT_LLM_API_KEY':'unit-test-value'}.items():monkeypatch.setenv(key,value)
    provider=ProposalProvider()
    async def complete(payload,progress):
        assert payload['max_tokens']==2048 and payload['thinking']=={'type':'disabled'}
        assert payload['stream_options']=={'include_usage':True}
        return {'usage':{'prompt_tokens':1,'completion_tokens':1}},'bad json'
    provider.transport.complete=complete
    metadata,response=await provider.generate({'scope':'TRAIN_ONLY'})
    assert metadata['usage']['prompt_tokens']==1 and response=={'invalid_output':'JSON_DECODE_REJECTED'}
    monkeypatch.setenv('AGENT_LLM_BASE_URL','https://unreviewed.example.invalid')
    with pytest.raises(ValueError,match='NOT_REVIEWED'):ProposalProvider(credentials=False)
