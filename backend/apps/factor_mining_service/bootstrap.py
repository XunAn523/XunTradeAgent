"""Compose the durable F1 queue independently of legacy research routes."""
from dataclasses import dataclass
import os

from apps.mvp_service.config import MvpResearchSettings
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository


@dataclass
class FactorMiningServices:
    repository: PostgresMiningRepository | None
    snapshots: object
    database_url: str
    enabled: bool

    async def close(self):
        if self.repository is not None:
            await self.repository.close()


def build_factor_mining_services(snapshots) -> FactorMiningServices:
    settings=MvpResearchSettings.from_environment()
    switch=os.getenv("FACTOR_MINING_ENABLED","0").casefold()
    if switch not in {"0","1","true","false"}:
        raise ValueError("FACTOR_MINING_ENABLED must be 0 or 1")
    repository=PostgresMiningRepository(settings.database_url) if settings.backend=="postgres" else None
    return FactorMiningServices(repository,snapshots,settings.database_url,switch in {"1","true"})
