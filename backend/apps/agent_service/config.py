from __future__ import annotations

import os
from dataclasses import dataclass

from apps.market_gateway.config import MarketGatewaySettings


@dataclass(frozen=True, slots=True)
class AgentSettings:
    run_backend: str
    database_url: str

    @classmethod
    def from_environment(cls) -> "AgentSettings":
        market = MarketGatewaySettings.from_environment()
        default_backend = "postgres" if market.catalog_backend == "postgres" else "memory"
        return cls(
            run_backend=os.getenv("AGENT_RUN_BACKEND", default_backend).casefold(),
            database_url=market.database_url,
        )
