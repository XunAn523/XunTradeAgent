from __future__ import annotations

from typing import Protocol

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar
from platforms.data_hub.domain.instrument import AssetClass


class MarketFactStore(Protocol):
    """Append-only canonical market fact store; implementations never mutate a bar revision."""

    async def append_bar_revisions(
        self, *, asset_class: AssetClass, bars: tuple[CanonicalMarketBar, ...]
    ) -> None: ...

    async def latest_closed_bars(
        self, *, provider_id: str, instrument_id: str, timeframe: str, limit: int
    ) -> tuple[CanonicalMarketBar, ...]: ...

    async def close(self) -> None: ...
