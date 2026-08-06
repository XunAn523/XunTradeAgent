"""Canonical top-of-book and depth snapshot for display-only market data."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal


@dataclass(frozen=True, slots=True)
class OrderBookLevel:
    level: int
    price: Decimal
    quantity: Decimal

    def to_dict(self) -> dict[str, object]:
        return {
            "level": self.level,
            "price": format(self.price, "f"),
            "quantity": format(self.quantity, "f"),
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

    def to_dict(self) -> dict[str, object]:
        return {
            "instrument_id": self.instrument_id,
            "provider_id": self.provider_id,
            "provider_schema_version": self.provider_schema_version,
            "bids": [level.to_dict() for level in self.bids],
            "asks": [level.to_dict() for level in self.asks],
            "fetched_at": self.fetched_at.isoformat(),
            "observed_at": self.observed_at.isoformat(),
            "provider_latency_ms": self.provider_latency_ms,
        }
