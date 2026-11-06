"""Compose the user-strategy authoring service without leaking storage details."""

from __future__ import annotations

from dataclasses import dataclass
import os

from platforms.strategy_hub.application.authoring_service import (
    MemoryUserStrategyAuthoringService,
    PostgresUserStrategyAuthoringService,
)
from platforms.shared.runtime.database import resolve_database_url
from platforms.strategy_hub.application.runtime_service import UserStrategyRuntimeService
from platforms.trading_hub.application.paper_strategy_bindings import PaperStrategyBindings


@dataclass(frozen=True, slots=True)
class StrategyAuthoringServices:
    authoring: MemoryUserStrategyAuthoringService | PostgresUserStrategyAuthoringService
    runtime: UserStrategyRuntimeService | None = None
    evaluation_enabled: bool = True
    paper_bindings: PaperStrategyBindings | None = None

    async def close(self) -> None:
        if self.paper_bindings is not None:
            await self.paper_bindings.close()
        if self.runtime is not None:
            await self.runtime.close()
        await self.authoring.close()


def build_strategy_authoring_services(snapshots=None, factor_library=None) -> StrategyAuthoringServices:
    backend = os.getenv("STRATEGY_STATE_BACKEND", os.getenv("MVP_RESEARCH_BACKEND", "memory")).casefold()
    if backend == "postgres":
        database_url = resolve_database_url()
        authoring = PostgresUserStrategyAuthoringService(database_url,factor_library=factor_library)
    elif backend == "memory":
        authoring = MemoryUserStrategyAuthoringService()
    else:
        raise ValueError("STRATEGY_STATE_BACKEND must be 'memory' or 'postgres'")
    switch = os.getenv("USER_STRATEGY_EVALUATION_ENABLED", "1").casefold()
    if switch not in {"0", "1", "true", "false"}:
        raise ValueError("USER_STRATEGY_EVALUATION_ENABLED must be 0 or 1")
    runtime = UserStrategyRuntimeService(database_url=database_url, authoring=authoring, snapshots=snapshots,factor_library=factor_library) if backend == "postgres" and snapshots is not None else None
    routing=os.getenv('PAPER_STRATEGY_ROUTING_ENABLED','0').casefold()
    if routing not in {'0','1','true','false'}:
        raise ValueError('PAPER_STRATEGY_ROUTING_ENABLED must be 0 or 1')
    persistent=backend=='postgres' and snapshots is not None
    enabled=routing in {'1','true'} and persistent and os.getenv('TRADING_STATE_BACKEND','memory').casefold()=='postgres' and factor_library is not None
    bindings=PaperStrategyBindings(database_url,authoring=authoring,snapshots=snapshots,factor_library=factor_library,enabled=enabled) if persistent else None
    return StrategyAuthoringServices(authoring=authoring,runtime=runtime,evaluation_enabled=switch in {'1','true'},paper_bindings=bindings)
