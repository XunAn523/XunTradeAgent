"""Compose the durable F1 queue independently of legacy research routes."""
from dataclasses import dataclass
import os
from pathlib import Path

from apps.mvp_service.config import MvpResearchSettings
from apps.mvp_service.bootstrap import build_artifact_store
from platforms.factor_hub.adapters.mining_artifacts import MiningArtifacts
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository
from platforms.factor_hub.application.factor_library import FactorLibrary


@dataclass
class FactorMiningServices:
    repository: PostgresMiningRepository | None
    snapshots: object
    database_url: str
    enabled: bool
    library: FactorLibrary | None = None
    preflight: object | None = None

    async def close(self):
        if self.repository is not None:
            await self.repository.close()
        if self.library is not None:
            await self.library.artifacts.close()


def build_factor_mining_services(snapshots) -> FactorMiningServices:
    settings=MvpResearchSettings.from_environment()
    switch=os.getenv("FACTOR_MINING_ENABLED","0").casefold()
    if switch not in {"0","1","true","false"}:
        raise ValueError("FACTOR_MINING_ENABLED must be 0 or 1")
    repository=PostgresMiningRepository(settings.database_url) if settings.backend=="postgres" else None
    library=FactorLibrary(repository,MiningArtifacts(settings.database_url,build_artifact_store(settings)),snapshots) if repository else None
    if repository is not None:
        from apps.factor_mining_service.worker import preparation_environment
        from platforms.factor_hub.application.preflight_service import FactorPreflightService
        preflight=FactorPreflightService(repository,environment=preparation_environment(settings),
            directory=Path(__file__).resolve().parents[2]/"var/factor_preflight")
    else:
        preflight=None
    return FactorMiningServices(repository,snapshots,settings.database_url,switch in {"1","true"},library,preflight)
