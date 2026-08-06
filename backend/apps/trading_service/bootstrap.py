"""Build the safe MVP execution graph and leave a single broker factory seam."""

from __future__ import annotations

from dataclasses import dataclass

from platforms.trading_hub.adapters.brokers.paper.broker import PaperBroker
from platforms.trading_hub.application.order_service import TradingOrderService
from platforms.trading_hub.factories.broker_factory import BrokerAdapterFactory


@dataclass(frozen=True, slots=True)
class TradingServices:
    orders: TradingOrderService


def build_trading_services() -> TradingServices:
    brokers = BrokerAdapterFactory([PaperBroker()])
    return TradingServices(orders=TradingOrderService(brokers))
