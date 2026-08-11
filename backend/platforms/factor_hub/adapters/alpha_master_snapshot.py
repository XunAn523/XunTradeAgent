"""Authorised AlphaMaster boundary for immutable XunTradeAgent snapshots.

This adapter is deliberately one-way: it reads a registered, SHA-verified
Parquet snapshot and materialises the small compatibility Parquet file expected
by AlphaMaster's ``ParquetDataManager``.  It never lets the reference engine
fetch a Provider, connect to MT5, or receive a broker credential.
"""

from __future__ import annotations

import asyncio
import io
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
from platforms.shared.ports.artifact_store import ArtifactStore


@dataclass(frozen=True, slots=True)
class AlphaMasterSnapshotFile:
    snapshot_id: str
    instrument_id: str
    timeframe: str
    path: Path
    bar_count: int


class AlphaMasterSnapshotAdapter:
    """Materialise only immutable canonical snapshots for AlphaMaster jobs."""

    def __init__(self, *, database_url: str, artifact_store: ArtifactStore) -> None:
        self._artifacts = PostgresArtifactRepository(database_url)
        self._artifact_store = artifact_store
        self._database_url = database_url
        self._pool: Any | None = None
        self._guard = asyncio.Lock()

    async def materialize(self, snapshot_id: str, destination: Path) -> AlphaMasterSnapshotFile:
        import pandas as pd
        import pyarrow.parquet as pq

        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select snapshot.snapshot_id, snapshot.parquet_artifact_id, member.instrument_id,
                   member.timeframe, snapshot.bar_count
              from market.dataset_snapshots snapshot
              join market.dataset_snapshot_members member on member.snapshot_id = snapshot.snapshot_id
             where snapshot.snapshot_id = $1::uuid and snapshot.state = 'READY'
             order by member.instrument_id, member.timeframe
             limit 1
            """,
            snapshot_id,
        )
        if row is None:
            raise ValueError("a READY dataset snapshot is required for AlphaMaster")
        artifact = await self._artifacts.find(str(row["parquet_artifact_id"]))
        if artifact is None:
            raise ValueError("dataset snapshot Parquet artifact is unavailable")
        canonical = pq.read_table(io.BytesIO(await self._artifact_store.open_verified(artifact))).to_pandas()
        if len(canonical) != int(row["bar_count"]):
            raise ValueError("dataset snapshot row count does not match its catalog")
        if len(canonical) < 3_000:
            raise ValueError("AlphaMaster requires at least 3000 closed bars")

        opened = pd.to_datetime(canonical["open_time"], utc=True)
        epoch = pd.Timestamp("1970-01-01", tz="UTC")
        seconds = ((opened - epoch) // pd.Timedelta(seconds=1)).astype("int64")
        frame = pd.DataFrame(
            {
                "time": seconds,
                "open": pd.to_numeric(canonical["open"]),
                "high": pd.to_numeric(canonical["high"]),
                "low": pd.to_numeric(canonical["low"]),
                "close": pd.to_numeric(canonical["close"]),
                "volume": pd.to_numeric(canonical["volume"]),
            }
        )
        if not frame[["open", "high", "low", "close", "volume"]].notna().all().all():
            raise ValueError("AlphaMaster snapshot contains non-numeric OHLCV values")
        if not (frame["high"] >= frame[["open", "close", "low"]].max(axis=1)).all():
            raise ValueError("AlphaMaster snapshot violates high-price bounds")
        if not (frame["low"] <= frame[["open", "close", "high"]].min(axis=1)).all():
            raise ValueError("AlphaMaster snapshot violates low-price bounds")

        destination.mkdir(parents=True, exist_ok=True)
        symbol = str(row["instrument_id"]).rsplit(":", 1)[-1]
        target = destination / f"{symbol}_{self._alpha_timeframe(str(row['timeframe']))}.parquet"
        frame.to_parquet(target, index=False)
        return AlphaMasterSnapshotFile(
            snapshot_id=str(row["snapshot_id"]),
            instrument_id=str(row["instrument_id"]),
            timeframe=str(row["timeframe"]),
            path=target,
            bar_count=len(frame),
        )

    async def close(self) -> None:
        await self._artifacts.close()
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._guard:
            if self._pool is None:
                import asyncpg

                self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=2)
        return self._pool

    @staticmethod
    def _alpha_timeframe(timeframe: str) -> str:
        return {"1d": "D1", "1h": "H1", "4h": "H4", "1m": "M1", "5m": "M5", "15m": "M15", "30m": "M30"}.get(timeframe, timeframe.upper())
