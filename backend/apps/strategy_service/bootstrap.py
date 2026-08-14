"""Compose the user-strategy authoring service without leaking storage details."""

from __future__ import annotations

from dataclasses import dataclass
import os

from platforms.strategy_hub.application.authoring_service import (
    MemoryUserStrategyAuthoringService,
    PostgresUserStrategyAuthoringService,
)


@dataclass(frozen=True, slots=True)
class StrategyAuthoringServices:
    authoring: MemoryUserStrategyAuthoringService | PostgresUserStrategyAuthoringService

    async def close(self) -> None:
        await self.authoring.close()


def build_strategy_authoring_services() -> StrategyAuthoringServices:
    backend = os.getenv("STRATEGY_STATE_BACKEND", os.getenv("MVP_RESEARCH_BACKEND", "memory")).casefold()
    if backend == "postgres":
        database_url = os.getenv(
            "DATABASE_URL",
            "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent",
        )
        authoring = PostgresUserStrategyAuthoringService(database_url)
    elif backend == "memory":
        authoring = MemoryUserStrategyAuthoringService()
    else:
        raise ValueError("STRATEGY_STATE_BACKEND must be 'memory' or 'postgres'")
    return StrategyAuthoringServices(authoring=authoring)
