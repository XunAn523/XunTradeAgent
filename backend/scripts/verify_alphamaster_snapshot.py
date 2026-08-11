"""Run the authorised AlphaMaster feature-engine smoke validation on a snapshot."""

from __future__ import annotations

import argparse
import asyncio
import sys
import tempfile
from pathlib import Path

from apps.market_gateway.config import MarketGatewaySettings
from apps.mvp_service.bootstrap import build_artifact_store
from apps.mvp_service.config import MvpResearchSettings
from platforms.factor_hub.adapters.alpha_master_runtime import alpha_master_root
from platforms.factor_hub.adapters.alpha_master_snapshot import AlphaMasterSnapshotAdapter


async def _run(snapshot_id: str) -> None:
    MarketGatewaySettings.from_environment()
    settings = MvpResearchSettings.from_environment()
    adapter = AlphaMasterSnapshotAdapter(
        database_url=settings.database_url,
        artifact_store=build_artifact_store(settings),
    )
    try:
        with tempfile.TemporaryDirectory(prefix="xuntradeagent-alphamaster-") as scratch:
            materialized = await adapter.materialize(snapshot_id, Path(scratch))
            root = alpha_master_root()
            if str(root) not in sys.path:
                sys.path.insert(0, str(root))
            from data_pipeline.parquet_manager import ParquetDataManager

            manager = ParquetDataManager(materialized.path)
            manager.load()
            features = manager.feat_tensor
            target = manager.target_ret
            if not bool(features.isfinite().all().item()):
                raise RuntimeError("AlphaMaster generated non-finite features")
            print(
                f"AlphaMaster snapshot verification passed "
                f"(snapshot={materialized.snapshot_id}, bars={materialized.bar_count}, "
                f"features={tuple(features.shape)}, target={tuple(target.shape)})"
            )
    finally:
        await adapter.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify a frozen XunTradeAgent snapshot with AlphaMaster")
    parser.add_argument("--snapshot-id", required=True)
    args = parser.parse_args()
    asyncio.run(_run(args.snapshot_id))


if __name__ == "__main__":
    main()
