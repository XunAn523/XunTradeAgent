from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from apps.market_gateway.bootstrap import MarketGatewayServices
from apps.mvp_service.config import MvpResearchSettings
from platforms.factor_hub.application.mvp_research_service import MvpResearchService
from platforms.factor_hub.application.postgres_research_service import PostgresResearchService
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.shared.adapters.object_store.s3_artifact_store import S3ArtifactStore
from platforms.shared.ports.artifact_store import ArtifactStore


@dataclass(frozen=True, slots=True)
class MvpServices:
    research: Any

    async def close(self) -> None:
        close = getattr(self.research, "close", None)
        if close is not None:
            await close()


def build_artifact_store(settings: MvpResearchSettings) -> ArtifactStore:
    if settings.artifact_store == "filesystem":
        return FilesystemArtifactStore(settings.artifact_local_dir)
    if settings.artifact_store == "s3":
        if not settings.s3_access_key or not settings.s3_secret_key:
            raise ValueError("S3_ACCESS_KEY and S3_SECRET_KEY are required when ARTIFACT_STORE=s3")
        return S3ArtifactStore(
            endpoint_url=settings.s3_endpoint_url,
            bucket=settings.s3_bucket,
            access_key=settings.s3_access_key,
            secret_key=settings.s3_secret_key,
        )
    raise ValueError("ARTIFACT_STORE must be 'filesystem' or 's3'")


def build_mvp_services(
    market: MarketGatewayServices, settings: MvpResearchSettings | None = None
) -> MvpServices:
    settings = settings or MvpResearchSettings.from_environment()
    if settings.backend == "memory":
        return MvpServices(research=MvpResearchService(market.query_bars, market.collector))
    if settings.backend != "postgres":
        raise ValueError("MVP_RESEARCH_BACKEND must be 'memory' or 'postgres'")
    store = build_artifact_store(settings)
    snapshots = DatasetSnapshotService(
        database_url=settings.database_url,
        artifact_store=store,
        query_bars=market.query_bars,
        history_reader=market.history_reader,
    )
    return MvpServices(
        research=PostgresResearchService(
            market.query_bars,
            market.collector,
            database_url=settings.database_url,
            artifact_store=store,
            snapshots=snapshots,
        )
    )
