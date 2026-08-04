"""Provider-neutral local watchlist records."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from platforms.data_hub.domain.instrument import AssetClass


LOCAL_WATCHLIST_OWNER_ID = "local"
DEFAULT_LOCAL_WATCHLIST = (
    ("EQUITY:CN.SSE:600519", "eastmoney_public"),
    ("EQUITY:CN.SZSE:000001", "eastmoney_public"),
)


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
    sort_order: int
    created_at: datetime
    updated_at: datetime
