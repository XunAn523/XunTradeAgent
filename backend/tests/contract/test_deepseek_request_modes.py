import pytest
from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import OpenAICompatibleTwoStageEngine
from platforms.agent_trading_hub.adapters.llm.provider_factory import provider_definitions_from_environment,ModelProviderEngineFactory
from platforms.shared.kernel.errors import AgentModelUnavailableError


def test_explicit_thinking_mode_reaches_real_engine_factory_and_usage_request(monkeypatch):
    monkeypatch.setenv('AGENT_LLM_API_KEY','test-key')
    definitions=provider_definitions_from_environment(providers_json='',legacy_provider_id='research_new',
        legacy_base_url='https://api.deepseek.com',legacy_model='deepseek-flash',default_timeout_seconds=60,
        default_max_retries=0,default_json_mode='auto',default_max_output_tokens=1536,default_thinking_mode='disabled')
    engine=ModelProviderEngineFactory(definitions).resolve('research_new')
    payload=engine._payload([{'role':'user','content':'Return JSON'}],stream=True)
    assert payload['thinking']=={'type':'disabled'} and payload['max_tokens']==1536
    assert payload['stream_options']=={'include_usage':True} and payload['response_format']=={'type':'json_object'}
    assert engine._stage_audit('stage1',[])['thinking_mode']=='disabled'


def test_default_does_not_inject_thinking_or_usage_into_other_gateways():
    engine=OpenAICompatibleTwoStageEngine(base_url='https://api.deepseek.com.example.invalid/v1',api_key='test',model='model')
    payload=engine._payload([],stream=True)
    assert 'thinking' not in payload and 'stream_options' not in payload


@pytest.mark.parametrize('mode',['off','',True,None,[],{}])
def test_unknown_thinking_mode_is_rejected(mode):
    with pytest.raises(ValueError): OpenAICompatibleTwoStageEngine(base_url='https://example.invalid',api_key='test',model='model',thinking_mode=mode)


async def test_trailing_json_fields_are_rejected_without_repair_or_automatic_retry():
    malformed='{"stage":"stage1"},"quality":"AVAILABLE"}'
    calls=[]
    def response(payload):
        calls.append(payload)
        return {'choices':[{'message':{'content':malformed}}],'usage':{'completion_tokens':12}}
    engine=OpenAICompatibleTwoStageEngine(base_url='https://api.deepseek.com',api_key='test',model='deepseek-flash',
        max_retries=0,max_output_tokens=1536,thinking_mode='disabled',request_json=response)
    with pytest.raises(AgentModelUnavailableError) as caught:
        await engine._run_stage(stage='stage1',system='Return one JSON object',request={},validator=lambda value:value,on_progress=None)
    assert len(calls)==1
    attempt=caught.value.details['engine_audit']['attempts'][0]
    assert attempt['response_text']==malformed and attempt['usage']=={'completion_tokens':12}
