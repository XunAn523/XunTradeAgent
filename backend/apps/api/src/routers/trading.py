"""Broker-neutral order API for the trading terminal MVP."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from hashlib import sha256
from datetime import datetime,timezone
from uuid import UUID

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
    # ``broker_id`` remains as a short-lived backward compatible field for
    # existing API callers.  New terminal and strategy callers select the
    # durable connection and account binding instead.
    broker_id: str | None = Field(default=None, min_length=1, max_length=80)
    connection_id: str | None = Field(default=None, min_length=1, max_length=80)
    account_binding_id: str | None = Field(default=None, min_length=1, max_length=80)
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


async def _intent_from_request(
    request: SubmitOrderRequest,
    market_services: MarketGatewayServices,
    client_order_id: str | None,
) -> OrderIntent:
    """Build one canonical intent from a crawler-owned server quote."""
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
    return _intent_with_quote(request,quote,client_order_id)


def _intent_with_quote(request:SubmitOrderRequest,quote:QuoteSnapshot,client_order_id:str|None) ->OrderIntent:
    quantity = _decimal(request.quantity, "quantity", required=True)
    if quantity is None:
        raise TradingOrderValidationError("quantity is required")
    return OrderIntent(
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
        client_order_id=client_order_id,
    )


async def _resolve_broker_id(request: SubmitOrderRequest, services: TradingServices) -> str:
    if request.connection_id is not None or request.account_binding_id is not None:
        if not request.connection_id or not request.account_binding_id:
            raise TradingOrderValidationError(
                "connection_id and account_binding_id must be selected together"
            )
        return await services.connections.resolve_broker(request.connection_id, request.account_binding_id)
    if request.broker_id:
        return request.broker_id
    raise TradingOrderValidationError("a trading connection and account must be selected")


@router.get("/brokers")
async def list_brokers(
    services: TradingServices = Depends(get_trading_services),
) -> dict[str, object]:
    return {"brokers": services.orders.list_capabilities()}


@router.get("/orders")
async def list_orders(
    broker_id: str | None = Query(default=None, min_length=1, max_length=80),
    connection_id: str | None = Query(default=None, min_length=1, max_length=80),
    account_binding_id: str | None = Query(default=None, min_length=1, max_length=80),
    services: TradingServices = Depends(get_trading_services),
) -> dict[str, object]:
    if connection_id is not None or account_binding_id is not None:
        if not connection_id or not account_binding_id:
            raise TradingOrderValidationError("connection_id and account_binding_id must be selected together")
        resolved_broker_id = await services.connections.resolve_broker(connection_id, account_binding_id)
    else:
        # Preserves the first paper-only MVP endpoint for old callers.
        resolved_broker_id = broker_id or "paper_simulator"
    return {"orders": await services.orders.list_orders(resolved_broker_id)}


@router.get("/connections")
async def list_connections(
    services: TradingServices = Depends(get_trading_services),
) -> dict[str, object]:
    return {"connections": await services.connections.list_connections()}


@router.post('/orders/{order_id}/cancel')
async def cancel_order(order_id:UUID,services:TradingServices=Depends(get_trading_services)):
    # The first persistent model has one local account; never accept an arbitrary
    # account or external broker override on the management endpoint.
    return {'order':await services.orders.cancel('paper_simulator',str(order_id))}


@router.get("/connections/{connection_id}/accounts")
async def list_connection_accounts(
    connection_id: str,
    services: TradingServices = Depends(get_trading_services),
) -> dict[str, object]:
    return {"accounts": await services.connections.list_accounts(connection_id)}


@router.post("/route-preview")
async def preview_order_route(
    request: SubmitOrderRequest,
    trading_services: TradingServices = Depends(get_trading_services),
    market_services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    """Run the same canonical validation path without accepting an order."""
    intent = await _intent_from_request(request, market_services, None)
    broker_id = await _resolve_broker_id(request, trading_services)
    capability = trading_services.orders.preview_route(broker_id, intent.asset_class)
    # Private validation is deliberately reused by submit rather than copied.
    trading_services.orders._validate(intent, trading_services.orders.capability(broker_id))
    execution=await trading_services.orders.execution_preview(broker_id,intent)
    return {
        "route_preview": {
            "valid": True,
            "broker_id": broker_id,
            "connection_id": request.connection_id,
            "account_binding_id": request.account_binding_id,
            "capability": capability,
            "quote": intent.quote.to_dict(),
            'execution':execution,
        }
    }


@router.post("/orders")
async def submit_order(
    request: SubmitOrderRequest,
    trading_services: TradingServices = Depends(get_trading_services),
    market_services: MarketGatewayServices = Depends(get_market_services),
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=8, max_length=120),
) -> dict[str, object]:
    broker_id = await _resolve_broker_id(request, trading_services)
    identity=_intent_with_quote(request,QuoteSnapshot(request.provider_id,request.instrument_id,request.quote_timeframe,
        Decimal('1'),datetime(1970,1,1,tzinfo=timezone.utc),'identity-only'),idempotency_key)
    existing=await trading_services.orders.existing(broker_id,identity)
    if existing is not None:
        return {'order':existing}
    intent = await _intent_from_request(request, market_services, idempotency_key)
    order = await trading_services.orders.submit(SubmitOrder(broker_id, intent))
    return {"order": order}
