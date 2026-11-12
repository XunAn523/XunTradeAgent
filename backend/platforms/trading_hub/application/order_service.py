"""Application service that validates canonical orders before broker routing."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from platforms.shared.kernel.errors import TradingBrokerNotAvailableError, TradingOrderValidationError
from platforms.trading_hub.domain.models import (
    BrokerCapability,
    BrokerStatus,
    OrderIntent,
    OrderSide,
    OrderType,
)
from platforms.trading_hub.factories.broker_factory import BrokerAdapterFactory
from platforms.data_hub.application.data_policy import authorize_source
from platforms.data_hub.domain.data_use import DataUse
from platforms.shared.runtime.stack import StackSettings


@dataclass(frozen=True, slots=True)
class SubmitOrder:
    broker_id: str
    intent: OrderIntent


class TradingOrderService:
    def __init__(self, brokers: BrokerAdapterFactory, *, database_url: str = "") -> None:
        self._brokers = brokers
        self._database_url = database_url

    def list_capabilities(self) -> list[dict[str, object]]:
        return [capability.to_dict() for capability in self._brokers.capabilities()]

    def capability(self, broker_id: str) -> BrokerCapability:
        """Return one configured adapter capability through the factory seam."""
        return self._brokers.create(broker_id).capability()

    def preview_route(self, broker_id: str, asset_class: object | None = None) -> dict[str, object]:
        """Validate a route without creating an order or talking to a broker.

        Both the strategy workbench and the trading terminal use this method.  It
        deliberately performs only deterministic capability checks: price,
        quantity and stop/take-profit validation still occurs immediately before
        an order is submitted with a server-side quote.
        """
        capability = self.capability(broker_id)
        if capability.status is not BrokerStatus.ENABLED:
            raise TradingBrokerNotAvailableError(f"Broker '{broker_id}' is not enabled")
        if asset_class is not None and asset_class not in capability.asset_classes:
            raise TradingOrderValidationError("The selected Broker does not support this asset class")
        return capability.to_dict()

    async def list_orders(self, broker_id: str) -> list[dict[str, object]]:
        return [order.to_dict() for order in await self._brokers.create(broker_id).list_orders()]

    async def cancel(self,broker_id,order_id):
        self._require_execution()
        cancel=getattr(self._brokers.create(broker_id),'cancel',None)
        if cancel is None:
            raise TradingBrokerNotAvailableError('The selected adapter does not support persistent order cancellation')
        return (await cancel(order_id)).to_dict()

    async def execution_preview(self,broker_id,intent):
        preview=getattr(self._brokers.create(broker_id),'preview',None)
        return await preview(intent) if preview is not None else None

    async def existing(self,broker_id: str,intent:OrderIntent):
        lookup=getattr(self._brokers.create(broker_id),'existing',None)
        if lookup is None:
            return None
        order=await lookup(intent)
        return order.to_dict() if order is not None else None

    async def submit(self, command: SubmitOrder) -> dict[str, object]:
        self._require_execution()
        adapter = self._brokers.create(command.broker_id)
        capability = adapter.capability()
        if capability.status is not BrokerStatus.ENABLED:
            raise TradingBrokerNotAvailableError(f"Broker '{command.broker_id}' is not enabled")
        self._validate(command.intent, capability)
        await authorize_source(self._database_url, command.intent.quote.provider_id,
                               command.intent.asset_class.value, DataUse.ORDER_INTENT)
        order = await adapter.submit(command.intent)
        return order.to_dict()

    @staticmethod
    def _require_execution():
        settings=StackSettings.from_environment()
        if settings.unified and settings.execution_mode!='paper':
            raise TradingOrderValidationError('Order commands are disabled in this research deployment')

    @staticmethod
    def _validate(intent: OrderIntent, capability: BrokerCapability) -> None:
        if intent.asset_class not in capability.asset_classes:
            raise TradingOrderValidationError("The selected Broker does not support this asset class")
        if not intent.quantity.is_finite() or intent.quantity <= Decimal("0"):
            raise TradingOrderValidationError("quantity must be a positive decimal")
        if not intent.quote.price.is_finite() or intent.quote.price <= Decimal("0"):
            raise TradingOrderValidationError("the server-side market quote is invalid")
        if intent.order_type is OrderType.LIMIT and (intent.limit_price is None or intent.limit_price <= 0):
            raise TradingOrderValidationError("limit_price is required for LIMIT orders")
        if intent.order_type is OrderType.MARKET and not capability.supports_market_orders:
            raise TradingOrderValidationError("The selected Broker does not support MARKET orders")
        if intent.order_type is OrderType.LIMIT and not capability.supports_limit_orders:
            raise TradingOrderValidationError("The selected Broker does not support LIMIT orders")
        if intent.limit_price is not None and (not intent.limit_price.is_finite() or intent.limit_price <= 0):
            raise TradingOrderValidationError("limit_price must be a positive decimal when supplied")
        if intent.stop_loss_price is not None:
            if not capability.supports_stop_loss:
                raise TradingOrderValidationError("The selected Broker does not support stop loss")
            if not intent.stop_loss_price.is_finite() or intent.stop_loss_price <= 0:
                raise TradingOrderValidationError("stop_loss_price must be positive or null")
            if intent.side is OrderSide.BUY and intent.stop_loss_price >= intent.quote.price:
                raise TradingOrderValidationError("BUY stop_loss_price must be below the server quote")
            if intent.side is OrderSide.SELL and intent.stop_loss_price <= intent.quote.price:
                raise TradingOrderValidationError("SELL stop_loss_price must be above the server quote")
        if intent.take_profit_price is not None:
            if not capability.supports_take_profit:
                raise TradingOrderValidationError("The selected Broker does not support take profit")
            if not intent.take_profit_price.is_finite() or intent.take_profit_price <= 0:
                raise TradingOrderValidationError("take_profit_price must be positive when supplied")
            if intent.side is OrderSide.BUY and intent.take_profit_price <= intent.quote.price:
                raise TradingOrderValidationError("BUY take_profit_price must be above the server quote")
            if intent.side is OrderSide.SELL and intent.take_profit_price >= intent.quote.price:
                raise TradingOrderValidationError("SELL take_profit_price must be below the server quote")
