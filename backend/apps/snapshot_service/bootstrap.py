"""Build the durable market snapshot service used by all research domains."""

from __future__ import annotations

from dataclasses import dataclass

from apps.market_gateway.bootstrap import MarketGatewayServices
from apps.mvp_service.bootstrap import build_artifact_store
from apps.mvp_service.config import MvpResearchSettings
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService


@dataclass(frozen=True, slots=True)
class SnapshotServices:
    snapshots: DatasetSnapshotService

    async def close(self) -> None:
        await self.snapshots.close()


def build_snapshot_services(
    market: MarketGatewayServices, settings: MvpResearchSettings | None = None
) -> SnapshotServices:
    settings = settings or MvpResearchSettings.from_environment()
    return SnapshotServices(
        snapshots=DatasetSnapshotService(
            database_url=settings.database_url,
            artifact_store=build_artifact_store(settings),
            query_bars=market.query_bars,
            history_reader=market.history_reader,
        )
    )
