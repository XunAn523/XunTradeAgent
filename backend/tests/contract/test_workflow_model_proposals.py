from decimal import Decimal

import pytest
from pydantic import ValidationError

from platforms.workflow_hub.domain.model_proposals import ProposalBatch,request_reservation,usage_upper


def test_reservation_covers_the_entire_context_at_peak_rates():
    assert request_reservation()==Decimal('2.02')
    assert usage_upper({'prompt_tokens':1000000,'completion_tokens':2048})<=request_reservation()
    assert usage_upper({'prompt_tokens':100,'completion_tokens':200})==Decimal('.0018')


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
