"""Reuse the existing PA engine on one reviewed Flash route, with no retries."""
from apps.agent_service.config import AgentSettings
from platforms.agent_trading_hub.adapters.llm.provider_factory import provider_definitions_from_environment
from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import OpenAICompatibleTwoStageEngine
from platforms.shared.runtime.database import resolve_environment_value
from platforms.workflow_hub.adapters.model_provider import ProposalProvider
from platforms.workflow_hub.adapters.pa_compact import COMPACT_PROMPT_VERSION, CompactPaperEngine
from platforms.factor_hub.domain.mining_contracts import canonical_hash

PROMPT_VERSION='pa-account-paper-v1'


class PAEngineProvider:
    def __init__(self, *, compact=False):
        self.compact = compact

    def metadata(self):
        version = COMPACT_PROMPT_VERSION if self.compact else PROMPT_VERSION
        route=ProposalProvider(credentials=False)
        return {'provider_id':route.provider_id,'configuration_hash':canonical_hash({'route':route.configuration_hash,'prompt_version':version,
            'engine':OpenAICompatibleTwoStageEngine.engine_id,'max_retries':0,'max_output_tokens':2048,'thinking':'disabled'}),
            'prompt_version':version,'origin':'LLM_API'}

    def engine(self):
        self.metadata()  # Validates the endpoint/model against the reviewed price policy.
        settings=AgentSettings.from_environment()
        definitions=provider_definitions_from_environment(providers_json=settings.llm_providers_json,legacy_provider_id=settings.llm_active_provider,
            legacy_base_url=settings.llm_base_url,legacy_model=settings.llm_model,default_timeout_seconds=60,default_max_retries=0,default_json_mode='required')
        definition=next(d for d in definitions if d.provider_id==settings.llm_active_provider)
        key=resolve_environment_value(definition.api_key_env)
        if not key:raise ValueError('PA_MODEL_CREDENTIAL_NOT_CONFIGURED')
        engine = CompactPaperEngine if self.compact else OpenAICompatibleTwoStageEngine
        return engine(base_url=definition.base_url,api_key=key,model=definition.model,timeout_seconds=60,
            max_retries=0,max_output_tokens=2048,thinking_mode='disabled',json_mode='json_object',request_profile='standard')
