from __future__ import annotations

from typing import Literal
from datetime import date

from platforms.data_hub.application.tick_history import tick_history

from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse

from apps.api.src.dependencies import get_market_services
from apps.market_gateway.bootstrap import MarketGatewayServices
from platforms.data_hub.application.market_data_collector import CollectionPriority
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_query import MAX_BAR_QUERY_LIMIT, Adjustment, BarQuery, CachePolicy
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.domain.data_use import source_policy
from platforms.shared.kernel.errors import CacheMissError


router = APIRouter(prefix="/v1/market", tags=["market"])


@router.get("/providers")
async def providers(services: MarketGatewayServices = Depends(get_market_services)) -> dict[str, object]:
    result = []
    for provider in services.providers.list():
        capability = provider.capabilities()
        result.append(
            {
                "provider_id": capability.provider_id,
                "data_use": source_policy(capability.provider_id).to_dict(),
                "status": capability.status.value,
                "source_kind": capability.source_kind.value,
                "quality_tier": capability.quality_tier.value,
                "asset_classes": sorted(value.value for value in capability.asset_classes),
                "native_timeframes": sorted(value.value for value in capability.native_timeframes),
                "derived_timeframes": sorted(value.value for value in capability.derived_timeframes),
                "supported_data_kinds": sorted(
                    value.value for value in capability.supported_data_kinds
                ),
                "supports_instrument_search": capability.supports_instrument_search,
            }
        )
    return {"providers": result}


@router.get("/instruments")
async def instruments(
    provider_id: str,
    query: str = Query(min_length=1, max_length=100),
    asset_class: AssetClass | None = None,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    return {
        "instruments": await services.search_instruments.execute(provider_id, query, asset_class)
    }


@router.get("/bars", response_model=None)
async def bars(
    provider_id: str,
    instrument_id: str,
    timeframe: CanonicalTimeframe,
    adjustment: Adjustment = Adjustment.NONE,
    limit: int = Query(default=MAX_BAR_QUERY_LIMIT, ge=1, le=MAX_BAR_QUERY_LIMIT),
    include_forming: bool = False,
    cache_policy: CachePolicy = CachePolicy.CACHE_FIRST,
    collection_priority: Literal["INTERACTIVE", "BACKGROUND"] = "INTERACTIVE",
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object] | JSONResponse:
    """Read only cache; enqueue a single crawler job when data needs refreshing."""

    query = BarQuery(
        provider_id=provider_id,
        instrument_id=instrument_id,
        timeframe=timeframe,
        adjustment=adjustment,
        limit=limit,
        include_forming=include_forming,
        cache_policy=CachePolicy.CACHE_ONLY,
    )
    priority = CollectionPriority[collection_priority]
    if cache_policy is not CachePolicy.CACHE_ONLY:
        await services.collector.request_bars(query, priority=priority)
    try:
        return (await services.query_bars.execute(query)).to_dict()
    except CacheMissError:
        return JSONResponse(
            status_code=202,
            content={
                "state": "PENDING",
                "retry_after_ms": 500,
                "message": "已加入市场数据采集队列，等待缓存快照。",
            },
        )


@router.get("/order-book", response_model=None)
async def order_book(
    provider_id: str,
    instrument_id: str,
    services: MarketGatewayServices = Depends(get_market_services),
    cache_only: bool = False,
) -> dict[str, object] | JSONResponse:
    """Read cached depth and leave public-web collection to the worker queue."""

    if not cache_only:
        await services.collector.request_order_book(provider_id, instrument_id)
    try:
        return (await services.query_order_book.read_cached(provider_id, instrument_id)).to_dict()
    except CacheMissError:
        return JSONResponse(
            status_code=202,
            content={
                "state": "PENDING",
                "retry_after_ms": 500,
                "message": "已加入盘口采集队列，等待缓存快照。",
            },
        )


@router.get("/ticks")
async def ticks(
    provider_id: str = Query(min_length=1, max_length=80),
    instrument_id: str = Query(min_length=1, max_length=160),
    kind: Literal["trade", "quote"] = "quote",
    limit: int = Query(default=100, ge=1, le=500),
    day: date | None = None,
    services: MarketGatewayServices = Depends(get_market_services),
):
    """Read observed Tick history only. This endpoint never enqueues a refresh."""
    return await tick_history(services, provider_id, instrument_id, kind, limit, day)


@router.get("/trade-tape", response_model=None)
async def trade_tape(
    provider_id: str,
    instrument_id: str,
    limit: int = Query(default=10_000, ge=1, le=10_000),
    services: MarketGatewayServices = Depends(get_market_services),
    cache_only: bool = False,
) -> dict[str, object] | JSONResponse:
    """Read cached public recent prints and enqueue one bounded refresh job."""

    if not cache_only:
        await services.collector.request_trade_tape(provider_id, instrument_id, limit)
    try:
        return (
            await services.query_trade_tape.read_cached(provider_id, instrument_id, limit)
        ).to_dict()
    except CacheMissError:
        return JSONResponse(
            status_code=202,
            content={
                "state": "PENDING",
                "retry_after_ms": 500,
                "message": "已加入逐笔成交采集队列，等待缓存快照。",
            },
        )
