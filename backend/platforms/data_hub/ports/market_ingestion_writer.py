"""Durable hand-off from provider collection to the event pipeline."""

from __future__ import annotations

from typing import Protocol

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar
from platforms.data_hub.domain.instrument import AssetClass


class MarketIngestionWriter(Protocol):
    """Atomically records a normalized provider batch and its outbox events.

    The data hub deliberately does not write ClickHouse on this port.  The
    collector's durable boundary is PostgreSQL; Flink owns the asynchronous
    normalization/revision projection into the analytical store.
    """

    async def record_bars(
        self,
        *,
        asset_class: AssetClass,
        bars: tuple[CanonicalMarketBar, ...],
    ) -> str | None:
        """Return the immutable ingestion batch identifier, or ``None`` for no bars."""

