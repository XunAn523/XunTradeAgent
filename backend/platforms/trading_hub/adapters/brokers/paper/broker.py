"""Safe paper broker used by the MVP trading terminal."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timezone

from platforms.data_hub.domain.instrument import AssetClass
from platforms.shared.kernel.ids import new_uuid7
from platforms.trading_hub.domain.order_identity import OrderIdentityConflict,client_key,order_request_hash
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
        self._requests:dict[str,tuple[str,BrokerOrder]]={}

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

    def _existing(self,key,identity):
        previous=self._requests.get(key)
        if previous is None:
            return None
        if previous[0]!=identity:
            raise OrderIdentityConflict('Idempotency-Key belongs to a different order request')
        return previous[1]

    async def existing(self,intent:OrderIntent) -> BrokerOrder | None:
        if intent.client_order_id is None:
            return None
        key,identity=client_key(intent.client_order_id),order_request_hash(intent)
        async with self._lock:
            return self._existing(key,identity)

    async def submit(self, intent: OrderIntent) -> BrokerOrder:
        key=client_key(new_uuid7() if intent.client_order_id is None else intent.client_order_id)
        intent=replace(intent,client_order_id=key)
        identity=order_request_hash(intent)
        async with self._lock:
            previous=self._existing(key,identity)
            if previous is not None:
                return previous
            order = BrokerOrder(
                order_id=new_uuid7(),
                broker_id=self._broker_id,
                status=OrderStatus.ACCEPTED,
                intent=intent,
                submitted_at=datetime.now(timezone.utc),
                broker_order_id=None,
                message="已由 Paper Broker 受理；不会发送到外部券商或交易所。",
            )
            self._orders.insert(0, order)
            self._requests[key]=(identity,order)
            return order

    async def list_orders(self) -> list[BrokerOrder]:
        async with self._lock:
            return list(self._orders)
