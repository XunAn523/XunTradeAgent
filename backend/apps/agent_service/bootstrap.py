from __future__ import annotations

from dataclasses import dataclass

from apps.agent_service.config import AgentSettings
from apps.market_gateway.bootstrap import MarketGatewayServices
from platforms.agent_trading_hub.adapters.repositories.in_memory_run_repository import (
    InMemoryAgentRunRepository,
)
from platforms.agent_trading_hub.adapters.repositories.pg_run_repository import PostgresAgentRunRepository
from platforms.agent_trading_hub.adapters.audit.local_json_audit_store import LocalJsonAgentAuditStore
from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import (
    OpenAICompatibleTwoStageEngine,
)
from platforms.agent_trading_hub.adapters.pa_agent.deterministic_engine import DeterministicPAEngine
from platforms.agent_trading_hub.application.resolve_analysis_input import (
    AnalysisInputGateway,
    AnalysisInputGatewayFactory,
)
from platforms.agent_trading_hub.application.run_analysis import RunAnalysis
from platforms.agent_trading_hub.ports.analysis_engine import TwoStageAnalysisEngine
from platforms.agent_trading_hub.ports.run_repository import AgentRunRepository


@dataclass(frozen=True, slots=True)
class AgentServices:
    inputs: AnalysisInputGateway
    input_factory: AnalysisInputGatewayFactory
    runs: RunAnalysis
    run_backend: str
    _repository: AgentRunRepository

    async def close(self) -> None:
        await self._repository.close()


def build_agent_services(
    market_services: MarketGatewayServices,
    settings: AgentSettings | None = None,
) -> AgentServices:
    settings = settings or AgentSettings.from_environment()
    repository: AgentRunRepository
    if settings.run_backend == "postgres":
        repository = PostgresAgentRunRepository(settings.database_url)
    elif settings.run_backend == "memory":
        repository = InMemoryAgentRunRepository()
    else:
        raise ValueError("AGENT_RUN_BACKEND must be 'memory' or 'postgres'")
    inputs = AnalysisInputGateway(market_services.query_bars)
    engine: TwoStageAnalysisEngine
    if settings.analysis_engine == "deterministic":
        engine = DeterministicPAEngine()
    elif settings.analysis_engine == "openai_compatible":
        engine = OpenAICompatibleTwoStageEngine(
            base_url=settings.llm_base_url,
            api_key=settings.llm_api_key,
            model=settings.llm_model,
            timeout_seconds=settings.llm_timeout_seconds,
            max_retries=settings.llm_max_retries,
        )
    else:
        raise ValueError("AGENT_ANALYSIS_ENGINE must be 'deterministic' or 'openai_compatible'")
    return AgentServices(
        inputs=inputs,
        input_factory=AnalysisInputGatewayFactory(inputs),
        runs=RunAnalysis(
            inputs,
            repository,
            engine,
            audit_store=LocalJsonAgentAuditStore(settings.audit_dir),
        ),
        run_backend=settings.run_backend,
        _repository=repository,
    )
