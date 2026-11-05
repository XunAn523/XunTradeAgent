"""Build the safe MVP execution graph and leave a single broker factory seam."""

from __future__ import annotations

from dataclasses import dataclass
import os

from platforms.trading_hub.adapters.brokers.paper.broker import PaperBroker
from platforms.trading_hub.adapters.brokers.paper.postgres_broker import PostgresPaperBroker
from platforms.trading_hub.application.order_service import TradingOrderService
from platforms.trading_hub.application.connection_service import (
    PostgresTradingConnectionService,
    TradingConnectionService,
)
from platforms.trading_hub.factories.broker_factory import BrokerAdapterFactory
from platforms.shared.runtime.database import resolve_database_url


@dataclass(frozen=True, slots=True)
class TradingServices:
    orders: TradingOrderService
    connections: TradingConnectionService

    async def close(self) -> None:
        await self.connections.close()
        for capability in self.orders.list_capabilities():
            adapter = self.orders._brokers.create(str(capability["broker_id"]))
            close = getattr(adapter, "close", None)
            if close is not None:
                await close()


def build_trading_services() -> TradingServices:
    backend = os.getenv("TRADING_STATE_BACKEND", "memory").casefold()
    if backend == "postgres":
        database_url = resolve_database_url()
        broker = PostgresPaperBroker(database_url)
    elif backend == "memory":
        broker = PaperBroker()
    else:
        raise ValueError("TRADING_STATE_BACKEND must be 'memory' or 'postgres'")
    brokers = BrokerAdapterFactory([broker])
    orders = TradingOrderService(brokers, database_url=database_url if backend == "postgres" else "")
    connections: TradingConnectionService
    if backend == "postgres":
        connections = PostgresTradingConnectionService(orders, database_url)
    else:
        connections = TradingConnectionService(orders)
    return TradingServices(orders=orders, connections=connections)
