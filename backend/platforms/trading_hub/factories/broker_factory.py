"""Registry for broker adapters; adding a broker never changes the API contract."""

from __future__ import annotations

from platforms.shared.kernel.errors import TradingBrokerNotAvailableError
from platforms.trading_hub.domain.models import BrokerCapability
from platforms.trading_hub.ports.broker_execution import BrokerExecutionAdapter


class BrokerAdapterFactory:
    def __init__(self, adapters: list[BrokerExecutionAdapter]) -> None:
        self._adapters = {adapter.capability().broker_id: adapter for adapter in adapters}

    def create(self, broker_id: str) -> BrokerExecutionAdapter:
        adapter = self._adapters.get(broker_id)
        if adapter is None:
            raise TradingBrokerNotAvailableError(f"Broker '{broker_id}' is not configured")
        return adapter

    def capabilities(self) -> list[BrokerCapability]:
        return [adapter.capability() for adapter in self._adapters.values()]
