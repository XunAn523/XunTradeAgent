"""Provider-neutral recent trade prints for display-only market tape."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum


class TradeSide(StrEnum):
    BUY = "BUY"
    SELL = "SELL"
    NEUTRAL = "NEUTRAL"
    UNKNOWN = "UNKNOWN"


class TradeTapeSnapshotStatus(StrEnum):
    LIVE = "LIVE"
    LAST_VALID_SNAPSHOT = "LAST_VALID_SNAPSHOT"


@dataclass(frozen=True, slots=True)
class TradePrint:
    """One provider-reported print; it is not an execution or broker fill."""

    sequence: int
    observed_at: datetime
    price: Decimal
    quantity: Decimal | None
    side: TradeSide

    def to_dict(self) -> dict[str, object]:
        return {
            "sequence": self.sequence,
            "observed_at": self.observed_at.isoformat(),
            "price": format(self.price, "f"),
            "quantity": format(self.quantity, "f") if self.quantity is not None else None,
            "side": self.side.value,
        }


@dataclass(frozen=True, slots=True)
class TradeTapeSnapshot:
    instrument_id: str
    provider_id: str
    provider_schema_version: str
    trades: tuple[TradePrint, ...]
    fetched_at: datetime
    observed_at: datetime
    provider_latency_ms: int
    snapshot_status: TradeTapeSnapshotStatus = TradeTapeSnapshotStatus.LIVE

    def to_dict(self) -> dict[str, object]:
        return {
            "instrument_id": self.instrument_id,
            "provider_id": self.provider_id,
            "provider_schema_version": self.provider_schema_version,
            "trades": [trade.to_dict() for trade in self.trades],
            "fetched_at": self.fetched_at.isoformat(),
            "observed_at": self.observed_at.isoformat(),
            "provider_latency_ms": self.provider_latency_ms,
            "snapshot_status": self.snapshot_status.value,
        }
