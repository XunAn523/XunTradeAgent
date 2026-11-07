import os
import pytest
from apps.market_gateway.config import _load_local_environment
from platforms.agent_trading_hub.adapters.llm.provider_factory import _credential_from_environment, provider_definitions_from_environment


def test_explicit_env_replaces_stale_model_and_preserves_blank_key(tmp_path, monkeypatch):
    monkeypatch.setenv('XUNTRADE_LOAD_LOCAL_CONFIG','1')
    keys=['AGENT_LLM_PROVIDERS_JSON','AGENT_LLM_API_KEY','AGENT_LLM_BASE_URL','AGENT_LLM_MODEL','AGENT_LLM_MAX_OUTPUT_TOKENS']
    for key in keys: monkeypatch.setenv(key,'old-inherited-setting')
    monkeypatch.delenv('UNRECOGNIZED_LOCAL_SECRET',raising=False)
    (tmp_path/'.env').write_text('AGENT_LLM_PROVIDERS_JSON=\nAGENT_LLM_API_KEY=\nAGENT_LLM_BASE_URL="https://example.invalid/v1"\nAGENT_LLM_MODEL=new-model\nAGENT_LLM_MAX_OUTPUT_TOKENS=1536\nUNRECOGNIZED_LOCAL_SECRET=ignored\n',encoding='utf-8-sig')
    (tmp_path/'.env.local').write_text('AGENT_LLM_API_KEY=old-local-key\nAGENT_LLM_MODEL=old-local-model\n',encoding='utf-8')
    _load_local_environment(tmp_path)
    assert os.environ['AGENT_LLM_PROVIDERS_JSON']=='' and _credential_from_environment('AGENT_LLM_API_KEY')==''
    assert os.environ['AGENT_LLM_MODEL']=='new-model' and 'UNRECOGNIZED_LOCAL_SECRET' not in os.environ
    definitions=provider_definitions_from_environment(providers_json=os.environ['AGENT_LLM_PROVIDERS_JSON'],
        legacy_provider_id='research_new',legacy_base_url=os.environ['AGENT_LLM_BASE_URL'],legacy_model=os.environ['AGENT_LLM_MODEL'],
        default_timeout_seconds=60,default_max_retries=0,default_json_mode='auto',default_max_output_tokens=1536)
    assert len(definitions)==1 and definitions[0].provider_id=='research_new' and definitions[0].max_output_tokens==1536
    # A fresh settings read observes a user edit; old .env.local cannot win.
    (tmp_path/'.env').write_text('AGENT_LLM_API_KEY="new-unit-key#literal"\n',encoding='utf-8')
    _load_local_environment(tmp_path)
    assert _credential_from_environment('AGENT_LLM_API_KEY')=='new-unit-key#literal'


def test_explicit_deployment_optout_never_loads_local_env_or_registry(tmp_path,monkeypatch):
    monkeypatch.setenv('XUNTRADE_LOAD_LOCAL_CONFIG','0')
    monkeypatch.setenv('AGENT_LLM_MODEL','injected-model')
    monkeypatch.delenv('XUNTRADE_TEST_UNCONFIGURED_KEY',raising=False)
    (tmp_path/'.env').write_text('AGENT_LLM_MODEL=file-model\n',encoding='utf-8')
    _load_local_environment(tmp_path)
    assert os.environ['AGENT_LLM_MODEL']=='injected-model'
    assert _credential_from_environment('XUNTRADE_TEST_UNCONFIGURED_KEY')==''
