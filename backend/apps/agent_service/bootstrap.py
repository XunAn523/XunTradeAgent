from __future__ import annotations

from dataclasses import dataclass

from apps.agent_service.config import AgentSettings
from apps.market_gateway.bootstrap import MarketGatewayServices
from platforms.agent_trading_hub.adapters.repositories.in_memory_run_repository import (
    InMemoryAgentRunRepository,
)
from platforms.agent_trading_hub.adapters.repositories.pg_run_repository import PostgresAgentRunRepository
from platforms.agent_trading_hub.application.resolve_analysis_input import (
    AnalysisInputGateway,
    AnalysisInputGatewayFactory,
)
from platforms.agent_trading_hub.application.run_analysis import RunAnalysis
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
    return AgentServices(
        inputs=inputs,
        input_factory=AnalysisInputGatewayFactory(inputs),
        runs=RunAnalysis(inputs, repository),
        run_backend=settings.run_backend,
        _repository=repository,
    )
