from __future__ import annotations

from dataclasses import dataclass

from apps.agent_service.config import AgentSettings
from apps.market_gateway.bootstrap import MarketGatewayServices
from apps.mvp_service.bootstrap import build_artifact_store
from apps.mvp_service.config import MvpResearchSettings
from platforms.agent_trading_hub.adapters.repositories.in_memory_run_repository import (
    InMemoryAgentRunRepository,
)
from platforms.agent_trading_hub.adapters.repositories.pg_run_repository import PostgresAgentRunRepository
from platforms.agent_trading_hub.adapters.audit.local_json_audit_store import LocalJsonAgentAuditStore
from platforms.agent_trading_hub.adapters.llm.provider_factory import (
    ModelProviderEngineFactory,
    provider_definitions_from_environment,
)
from platforms.agent_trading_hub.adapters.pa_agent.deterministic_engine import DeterministicPAEngine
from platforms.agent_trading_hub.application.resolve_analysis_input import (
    AnalysisInputGateway,
    AnalysisInputGatewayFactory,
)
from platforms.agent_trading_hub.application.run_analysis import RunAnalysis
from platforms.agent_trading_hub.ports.analysis_engine import (
    NamedAnalysisEngineResolver,
    TwoStageAnalysisEngine,
)
from platforms.agent_trading_hub.ports.run_repository import AgentRunRepository


@dataclass(frozen=True, slots=True)
class AgentServices:
    inputs: AnalysisInputGateway
    input_factory: AnalysisInputGatewayFactory
    runs: RunAnalysis
    run_backend: str
    active_model_provider_id: str
    _model_providers: NamedAnalysisEngineResolver | None
    _repository: AgentRunRepository

    async def close(self) -> None:
        await self.inputs.close()
        await self._repository.close()


def build_agent_services(
    market_services: MarketGatewayServices,
    settings: AgentSettings | None = None,
) -> AgentServices:
    settings = settings or AgentSettings.from_environment()
    repository: AgentRunRepository
    if settings.run_backend == "postgres":
        repository = PostgresAgentRunRepository(
            settings.database_url, build_artifact_store(MvpResearchSettings.from_environment())
        )
    elif settings.run_backend == "memory":
        repository = InMemoryAgentRunRepository()
    else:
        raise ValueError("AGENT_RUN_BACKEND must be 'memory' or 'postgres'")
    inputs = AnalysisInputGateway(market_services.query_bars, database_url=settings.database_url if settings.run_backend == "postgres" else "")
    engine: TwoStageAnalysisEngine
    model_providers: NamedAnalysisEngineResolver | None = None
    active_model_provider_id = "deterministic"
    if settings.analysis_engine == "deterministic":
        engine = DeterministicPAEngine()
    elif settings.analysis_engine == "openai_compatible":
        definitions = provider_definitions_from_environment(
            providers_json=settings.llm_providers_json,
            legacy_provider_id=settings.llm_active_provider,
            legacy_base_url=settings.llm_base_url,
            legacy_model=settings.llm_model,
            default_timeout_seconds=settings.llm_timeout_seconds,
            default_max_retries=settings.llm_max_retries,
            default_max_output_tokens=settings.llm_max_output_tokens,
            default_thinking_mode=settings.llm_thinking_mode,
            default_json_mode=settings.llm_json_mode,
        )
        model_providers = ModelProviderEngineFactory(definitions)
        active_model_provider_id = settings.llm_active_provider
        engine = model_providers.resolve(active_model_provider_id)
    else:
        raise ValueError("AGENT_ANALYSIS_ENGINE must be 'deterministic' or 'openai_compatible'")
    return AgentServices(
        inputs=inputs,
        input_factory=AnalysisInputGatewayFactory(inputs),
        runs=RunAnalysis(
            inputs,
            repository,
            engine,
            model_provider_resolver=model_providers,
            default_model_provider_id=active_model_provider_id,
            audit_store=LocalJsonAgentAuditStore(settings.audit_dir),
        ),
        run_backend=settings.run_backend,
        active_model_provider_id=active_model_provider_id,
        _model_providers=model_providers,
        _repository=repository,
    )
