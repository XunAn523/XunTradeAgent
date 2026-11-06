"""Canonical, broker-neutral contracts for the trading middle platform."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


class BrokerStatus(StrEnum):
    ENABLED = "ENABLED"
    RESERVED = "RESERVED"
    DISABLED = "DISABLED"


class ExecutionMode(StrEnum):
    PAPER = "PAPER"
    LIVE = "LIVE"


class OrderSide(StrEnum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(StrEnum):
    MARKET = "MARKET"
    LIMIT = "LIMIT"


class TimeInForce(StrEnum):
    DAY = "DAY"
    GTC = "GTC"


class OrderStatus(StrEnum):
    ACCEPTED = "ACCEPTED"
    PARTIALLY_FILLED = 'PARTIALLY_FILLED'
    REJECTED = "REJECTED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"


@dataclass(frozen=True, slots=True)
class BrokerCapability:
    broker_id: str
    display_name: str
    status: BrokerStatus
    execution_mode: ExecutionMode
    asset_classes: frozenset[AssetClass]
    supports_market_orders: bool
    supports_limit_orders: bool
    supports_stop_loss: bool
    supports_take_profit: bool
    supports_positions: bool
    connection_required: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "broker_id": self.broker_id,
            "display_name": self.display_name,
            "status": self.status.value,
            "execution_mode": self.execution_mode.value,
            "asset_classes": sorted(asset.value for asset in self.asset_classes),
            "supports_market_orders": self.supports_market_orders,
            "supports_limit_orders": self.supports_limit_orders,
            "supports_stop_loss": self.supports_stop_loss,
            "supports_take_profit": self.supports_take_profit,
            "supports_positions": self.supports_positions,
            "connection_required": self.connection_required,
        }


@dataclass(frozen=True, slots=True)
class QuoteSnapshot:
    provider_id: str
    instrument_id: str
    timeframe: CanonicalTimeframe
    price: Decimal
    observed_at: datetime
    source_hash: str

    def to_dict(self) -> dict[str, object]:
        return {
            "provider_id": self.provider_id,
            "instrument_id": self.instrument_id,
            "timeframe": self.timeframe.value,
            "price": str(self.price),
            "observed_at": self.observed_at.isoformat(),
            "source_hash": self.source_hash,
        }


@dataclass(frozen=True, slots=True)
class OrderIntent:
    instrument_id: str
    asset_class: AssetClass
    side: OrderSide
    order_type: OrderType
    quantity: Decimal
    limit_price: Decimal | None
    stop_loss_price: Decimal | None
    take_profit_price: Decimal | None
    time_in_force: TimeInForce
    quote: QuoteSnapshot
    client_order_id: str | None = None


@dataclass(frozen=True, slots=True)
class BrokerOrder:
    order_id: str
    broker_id: str
    status: OrderStatus
    intent: OrderIntent
    submitted_at: datetime
    broker_order_id: str | None
    message: str
    filled_quantity: Decimal | None = None
    total_fees: Decimal | None = None
    execution_version: str | None = None
    source_type: str = 'MANUAL'
    source_id: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "order_id": self.order_id,
            "broker_id": self.broker_id,
            "status": self.status.value,
            "instrument_id": self.intent.instrument_id,
            "asset_class": self.intent.asset_class.value,
            "side": self.intent.side.value,
            "order_type": self.intent.order_type.value,
            "quantity": str(self.intent.quantity),
            "limit_price": str(self.intent.limit_price) if self.intent.limit_price is not None else None,
            "stop_loss_price": str(self.intent.stop_loss_price) if self.intent.stop_loss_price is not None else None,
            "take_profit_price": str(self.intent.take_profit_price) if self.intent.take_profit_price is not None else None,
            "time_in_force": self.intent.time_in_force.value,
            "quote": self.intent.quote.to_dict(),
            "submitted_at": self.submitted_at.isoformat(),
            "broker_order_id": self.broker_order_id,
            "client_order_id": self.intent.client_order_id,
            "message": self.message,
            'filled_quantity':str(self.filled_quantity) if self.filled_quantity is not None else None,
            'total_fees':str(self.total_fees) if self.total_fees is not None else None,
            'execution_version':self.execution_version,
            'source_type':self.source_type,
            'source_id':self.source_id,
        }
