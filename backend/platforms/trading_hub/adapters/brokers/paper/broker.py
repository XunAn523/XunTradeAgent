"""Safe paper broker used by the MVP trading terminal."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

from platforms.data_hub.domain.instrument import AssetClass
from platforms.shared.kernel.ids import new_uuid7
from platforms.trading_hub.domain.models import (
    BrokerCapability,
    BrokerOrder,
    BrokerStatus,
    ExecutionMode,
    OrderIntent,
    OrderStatus,
)


class PaperBroker:
    """Accepts auditable paper intents and never contacts an external broker."""

    _broker_id = "paper_simulator"

    def __init__(self) -> None:
        self._orders: list[BrokerOrder] = []
        self._lock = asyncio.Lock()

    def capability(self) -> BrokerCapability:
        return BrokerCapability(
            broker_id=self._broker_id,
            display_name="本地 Paper Broker",
            status=BrokerStatus.ENABLED,
            execution_mode=ExecutionMode.PAPER,
            asset_classes=frozenset(AssetClass),
            supports_market_orders=True,
            supports_limit_orders=True,
            supports_stop_loss=True,
            supports_take_profit=True,
            supports_positions=False,
            connection_required=False,
        )

    async def submit(self, intent: OrderIntent) -> BrokerOrder:
        order = BrokerOrder(
            order_id=new_uuid7(),
            broker_id=self._broker_id,
            status=OrderStatus.ACCEPTED,
            intent=intent,
            submitted_at=datetime.now(timezone.utc),
            broker_order_id=None,
            message="已由 Paper Broker 受理；不会发送到外部券商或交易所。",
        )
        async with self._lock:
            self._orders.insert(0, order)
        return order

    async def list_orders(self) -> list[BrokerOrder]:
        async with self._lock:
            return list(self._orders)
