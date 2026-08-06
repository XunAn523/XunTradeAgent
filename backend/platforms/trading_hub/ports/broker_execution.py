"""Port implemented by every broker or paper-execution adapter."""

from __future__ import annotations

from typing import Protocol

from platforms.trading_hub.domain.models import BrokerCapability, BrokerOrder, OrderIntent


class BrokerExecutionAdapter(Protocol):
    def capability(self) -> BrokerCapability:
        """Describe availability and normalized execution capabilities."""

    async def submit(self, intent: OrderIntent) -> BrokerOrder:
        """Submit an already validated canonical intent."""

    async def list_orders(self) -> list[BrokerOrder]:
        """Return orders visible to the current terminal workspace."""
