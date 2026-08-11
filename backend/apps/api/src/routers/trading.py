"""Broker-neutral order API for the trading terminal MVP."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from hashlib import sha256

from fastapi import APIRouter, Depends, Header, Query
from pydantic import BaseModel, Field

from apps.api.src.dependencies import get_market_services, get_trading_services
from apps.market_gateway.bootstrap import MarketGatewayServices
from apps.trading_service.bootstrap import TradingServices
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_query import BarQuery, CachePolicy
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.kernel.errors import CacheMissError, TradingOrderValidationError
from platforms.trading_hub.application.order_service import SubmitOrder
from platforms.trading_hub.domain.models import (
    OrderIntent,
    OrderSide,
    OrderType,
    QuoteSnapshot,
    TimeInForce,
)


router = APIRouter(prefix="/v1/trading", tags=["trading-terminal"])


class SubmitOrderRequest(BaseModel):
    broker_id: str = Field(min_length=1, max_length=80)
    provider_id: str = Field(min_length=1, max_length=80)
    instrument_id: str = Field(min_length=1, max_length=160)
    asset_class: AssetClass
    side: OrderSide
    order_type: OrderType = OrderType.MARKET
    quantity: str = Field(min_length=1, max_length=40)
    limit_price: str | None = Field(default=None, max_length=40)
    # The field is required by the normalized order contract; its value may be null.
    stop_loss_price: str | None
    take_profit_price: str | None = Field(default=None, max_length=40)
    time_in_force: TimeInForce = TimeInForce.DAY
    quote_timeframe: CanonicalTimeframe = CanonicalTimeframe.M1


def _decimal(value: str | None, field: str, *, required: bool = False) -> Decimal | None:
    if value is None:
        if required:
            raise TradingOrderValidationError(f"{field} is required")
        return None
    try:
        decimal = Decimal(value)
    except (InvalidOperation, ValueError) as exc:
        raise TradingOrderValidationError(f"{field} must be a decimal string") from exc
    if not decimal.is_finite():
        raise TradingOrderValidationError(f"{field} must be finite")
    return decimal


@router.get("/brokers")
async def list_brokers(
    services: TradingServices = Depends(get_trading_services),
) -> dict[str, object]:
    return {"brokers": services.orders.list_capabilities()}


@router.get("/orders")
async def list_orders(
    broker_id: str = Query(default="paper_simulator", min_length=1, max_length=80),
    services: TradingServices = Depends(get_trading_services),
) -> dict[str, object]:
    return {"orders": await services.orders.list_orders(broker_id)}


@router.post("/orders")
async def submit_order(
    request: SubmitOrderRequest,
    trading_services: TradingServices = Depends(get_trading_services),
    market_services: MarketGatewayServices = Depends(get_market_services),
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=8, max_length=120),
) -> dict[str, object]:
    """Use a crawler-owned cached quote before routing a canonical intent."""
    quote_query = BarQuery(
        provider_id=request.provider_id,
        instrument_id=request.instrument_id,
        timeframe=request.quote_timeframe,
        limit=2,
        include_forming=True,
        cache_policy=CachePolicy.CACHE_ONLY,
    )
    try:
        quote_result = await market_services.query_bars.execute(quote_query)
    except CacheMissError as exc:
        await market_services.collector.request_bars(quote_query)
        raise TradingOrderValidationError(
            "No cached server-side market quote is available; retry after data collection finishes"
        ) from exc
    if not quote_result.bars:
        raise TradingOrderValidationError("No server-side market quote is available for this order")
    latest = quote_result.bars[-1]
    quote_material = ":".join((
        request.provider_id,
        request.instrument_id,
        latest.open_time.isoformat(),
        str(latest.close),
        quote_result.observed_at.isoformat(),
    ))
    quote = QuoteSnapshot(
        provider_id=request.provider_id,
        instrument_id=request.instrument_id,
        timeframe=request.quote_timeframe,
        price=latest.close,
        observed_at=quote_result.observed_at,
        source_hash=sha256(quote_material.encode("utf-8")).hexdigest()[:20],
    )
    quantity = _decimal(request.quantity, "quantity", required=True)
    if quantity is None:  # Narrowed for the domain's non-null quantity contract.
        raise TradingOrderValidationError("quantity is required")
    intent = OrderIntent(
        instrument_id=request.instrument_id,
        asset_class=request.asset_class,
        side=request.side,
        order_type=request.order_type,
        quantity=quantity,
        limit_price=_decimal(request.limit_price, "limit_price"),
        stop_loss_price=_decimal(request.stop_loss_price, "stop_loss_price"),
        take_profit_price=_decimal(request.take_profit_price, "take_profit_price"),
        time_in_force=request.time_in_force,
        quote=quote,
        client_order_id=idempotency_key,
    )
    order = await trading_services.orders.submit(SubmitOrder(request.broker_id, intent))
    return {"order": order}
