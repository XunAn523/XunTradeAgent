"""Provider-neutral local watchlist records."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from platforms.data_hub.domain.instrument import AssetClass, Instrument


LOCAL_WATCHLIST_OWNER_ID = "local"
DEFAULT_LOCAL_WATCHLIST = (
    ("EQUITY:CN.SSE:600519", "eastmoney_public"),
    ("EQUITY:CN.SZSE:000001", "eastmoney_public"),
)


class WatchlistMarketScope(StrEnum):
    """First-level watchlist market partition, derived from canonical instruments."""

    CN_A_SHARE = "CN_A_SHARE"
    US_EQUITY = "US_EQUITY"
    FX = "FX"
    FUTURE = "FUTURE"
    CRYPTO = "CRYPTO"
    OTHER = "OTHER"

    @property
    def asset_class(self) -> AssetClass:
        return {
            self.CN_A_SHARE: AssetClass.EQUITY,
            self.US_EQUITY: AssetClass.EQUITY,
            self.FX: AssetClass.FX_SPOT,
            self.FUTURE: AssetClass.FUTURE,
            self.CRYPTO: AssetClass.CRYPTO,
        }.get(self, AssetClass.CFD)


def market_scope_for_instrument(instrument: Instrument) -> WatchlistMarketScope:
    """Map a canonical instrument to a stable, provider-neutral UI market scope."""

    if instrument.asset_class is AssetClass.EQUITY:
        if instrument.venue_id in {"CN.SSE", "CN.SZSE", "CN.BSE"}:
            return WatchlistMarketScope.CN_A_SHARE
        if instrument.venue_id.startswith("US."):
            return WatchlistMarketScope.US_EQUITY
    if instrument.asset_class in {AssetClass.FX_SPOT, AssetClass.FX_FORWARD}:
        return WatchlistMarketScope.FX
    if instrument.asset_class is AssetClass.FUTURE:
        return WatchlistMarketScope.FUTURE
    if instrument.asset_class is AssetClass.CRYPTO:
        return WatchlistMarketScope.CRYPTO
    return WatchlistMarketScope.OTHER


@dataclass(frozen=True, slots=True)
class WatchlistEntry:
    owner_id: str
    instrument_id: str
    provider_id: str
    sort_order: int
    added_at: datetime
    group_id: str | None = None


@dataclass(frozen=True, slots=True)
class WatchlistGroup:
    group_id: str
    owner_id: str
    name: str
    asset_class: AssetClass | None
    market_scope: WatchlistMarketScope | None
    sort_order: int
    created_at: datetime
    updated_at: datetime
