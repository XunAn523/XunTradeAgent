import pytest
from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import OpenAICompatibleTwoStageEngine
from platforms.agent_trading_hub.adapters.llm.provider_factory import ModelProviderDefinition, ModelProviderEngineFactory
from platforms.shared.kernel.errors import AgentTradeSignalInvalidError, AgentModelUnavailableError


def definition(**overrides):
    return ModelProviderDefinition.from_dict(dict(provider_id='budget_model', base_url='http://127.0.0.1/v1',
        model='test', api_key_env='BUDGET_MODEL_KEY', **overrides), default_timeout_seconds=5,
        default_max_retries=0, default_json_mode='prompt_only')


@pytest.mark.parametrize('limit', [None, True, 127, 8193, 512.5, '512'])
def test_provider_and_engine_reject_invalid_limits(limit):
    with pytest.raises(ValueError): definition(max_output_tokens=limit)
    with pytest.raises(ValueError): OpenAICompatibleTwoStageEngine(base_url='http://localhost',api_key='test',model='test',max_output_tokens=limit)


async def test_configured_limit_reaches_request_and_invalid_response_retains_usage_without_retry(monkeypatch):
    monkeypatch.setenv('BUDGET_MODEL_KEY','unit-secret')
    engine=ModelProviderEngineFactory((definition(max_output_tokens=1024),)).resolve('budget_model')
    requests=[]
    def response(payload):
        requests.append(payload)
        return {'choices':[{'message':{'content':'{}'}}], 'usage':{'prompt_tokens':80,'completion_tokens':10}}
    engine._request_json=response
    def invalid(_): raise AgentTradeSignalInvalidError('controlled validation failure',details={'errors':['invalid']})
    with pytest.raises(AgentTradeSignalInvalidError) as caught:
        await engine._run_stage(stage='stage1',system='test',request={},validator=invalid,on_progress=None)
    assert len(requests)==1 and requests[0]['max_tokens']==1024
    audit=caught.value.details['engine_audit']
    assert audit['max_attempts']==1 and audit['max_output_tokens']==1024
    assert audit['attempts'][0]['usage']=={'prompt_tokens':80,'completion_tokens':10}
    assert 'unit-secret' not in str(audit)


async def test_non_json_response_retains_usage_and_does_not_drop_the_output_limit():
    requests=[]
    def response(payload):
        requests.append(payload)
        return {'choices':[{'message':{'content':'invalid JSON'}}], 'usage':{'completion_tokens':12}}
    engine=OpenAICompatibleTwoStageEngine(base_url='http://localhost',api_key='unit-secret',model='test',
        max_output_tokens=128,max_retries=0,request_json=response)
    with pytest.raises(AgentModelUnavailableError) as caught:
        await engine._run_stage(stage='stage1',system='test',request={},validator=lambda value:value,on_progress=None)
    assert len(requests)==1 and requests[0]['max_tokens']==128
    assert caught.value.details['engine_audit']['attempts'][0]['usage']=={'completion_tokens':12}
