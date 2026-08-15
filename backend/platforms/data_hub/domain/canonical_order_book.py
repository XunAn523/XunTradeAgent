"""Canonical top-of-book and depth snapshot for display-only market data."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum


class OrderBookSnapshotStatus(StrEnum):
    """Whether the depth came from the current request or the last valid frame."""

    LIVE = "LIVE"
    LAST_VALID_SNAPSHOT = "LAST_VALID_SNAPSHOT"


@dataclass(frozen=True, slots=True)
class OrderBookLevel:
    level: int
    price: Decimal
    quantity: Decimal | None

    def to_dict(self) -> dict[str, object]:
        return {
            "level": self.level,
            "price": format(self.price, "f"),
            "quantity": format(self.quantity, "f") if self.quantity is not None else None,
        }


@dataclass(frozen=True, slots=True)
class OrderBookSnapshot:
    instrument_id: str
    provider_id: str
    provider_schema_version: str
    bids: tuple[OrderBookLevel, ...]
    asks: tuple[OrderBookLevel, ...]
    fetched_at: datetime
    observed_at: datetime
    provider_latency_ms: int
    snapshot_status: OrderBookSnapshotStatus = OrderBookSnapshotStatus.LIVE
    last_price: Decimal | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "instrument_id": self.instrument_id,
            "provider_id": self.provider_id,
            "provider_schema_version": self.provider_schema_version,
            "bids": [level.to_dict() for level in self.bids],
            "asks": [level.to_dict() for level in self.asks],
            "last_price": format(self.last_price, "f") if self.last_price is not None else None,
            "fetched_at": self.fetched_at.isoformat(),
            "observed_at": self.observed_at.isoformat(),
            "provider_latency_ms": self.provider_latency_ms,
            "snapshot_status": self.snapshot_status.value,
        }
