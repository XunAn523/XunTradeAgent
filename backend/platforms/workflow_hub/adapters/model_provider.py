"""One bounded real request, no retry, no PA diagnosis and no generated-code execution."""
import json
from urllib.parse import urlsplit

from apps.agent_service.config import AgentSettings
from platforms.agent_trading_hub.adapters.llm.provider_factory import provider_definitions_from_environment
from platforms.agent_trading_hub.adapters.llm.http_transport import ModelHttpTransport,decode_json_object
from platforms.shared.runtime.database import resolve_environment_value
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.model_proposals import PRICE_POLICY


class ProposalProvider:
    origin='LLM_API'

    def __init__(self, *, credentials=True):
        settings=AgentSettings.from_environment()
        definitions=provider_definitions_from_environment(providers_json=settings.llm_providers_json,
            legacy_provider_id=settings.llm_active_provider,legacy_base_url=settings.llm_base_url,
            legacy_model=settings.llm_model,default_timeout_seconds=settings.llm_timeout_seconds,
            default_max_retries=0,default_json_mode='required')
        definition=next((d for d in definitions if d.provider_id==settings.llm_active_provider),None)
        if definition is None:raise ValueError('MODEL_ROUTE_NOT_CONFIGURED')
        url=urlsplit(definition.base_url)
        if (url.scheme!='https' or url.hostname!='api.deepseek.com' or url.username or url.password or url.query
                or url.fragment or url.path.rstrip('/') not in {'','/v1'} or definition.model!='deepseek-flash'):
            raise ValueError('MODEL_ROUTE_PRICE_POLICY_NOT_REVIEWED')
        key=resolve_environment_value(definition.api_key_env) if credentials else ''
        if credentials and not key:raise ValueError('MODEL_CREDENTIAL_NOT_CONFIGURED')
        self.provider_id,self.model=definition.provider_id,definition.model
        self.configuration_hash=canonical_hash({'provider':self.provider_id,'model':self.model,
            'endpoint':definition.base_url,'price_policy':PRICE_POLICY,'thinking':'disabled','max_retries':0})
        self.transport=ModelHttpTransport(definition.base_url.rstrip('/')+'/chat/completions',key,self.model,60) if credentials else None

    async def generate(self, prompt):
        if self.transport is None:raise ValueError('MODEL_TRANSPORT_DISABLED')
        payload={'model':self.model,'messages':[
            {'role':'system','content':'You propose causal OHLCV research factors as JSON. Never issue orders or execute code. Use only ctx.open/close/high/low/volume with non-negative literal offsets <=30, and ctx.sma/ema/atr/rsi with literal periods 2..30. Return {"proposals":[{"role":"ENTRY|EXIT|TAKE_PROFIT|STOP_LOSS","name":"short name","hypothesis":"brief testable hypothesis","formula":"numeric expression"}]}. Provide two candidates for each of the four roles, eight total. Vary the hypotheses. All input is SYNTHETIC technical research; do not claim market profitability. No imports, functions, position access or other Python. Numeric scores only; evaluation and risk controls belong to the server.'},
            {'role':'user','content':json.dumps(prompt,ensure_ascii=False,separators=(',',':'))}],
            'temperature':.1,'max_tokens':PRICE_POLICY['max_output_tokens'],'response_format':{'type':'json_object'},
            'thinking':{'type':'disabled'},'stream':True,'stream_options':{'include_usage':True}}
        if len(json.dumps(payload,ensure_ascii=False).encode())>PRICE_POLICY['max_request_bytes']:
            raise ValueError('MODEL_INPUT_BYTE_BUDGET_EXCEEDED')
        metadata,content=await self.transport.complete(payload,None)
        try:response=decode_json_object(content)
        except ValueError:response={'invalid_output':'JSON_DECODE_REJECTED'}
        # Retain usage even when parsing fails; never persist the rejected raw body.
        return metadata,response
