from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from apps.api.src.dependencies import get_market_services
from apps.market_gateway.bootstrap import MarketGatewayServices
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_query import Adjustment, BarQuery, CachePolicy
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


router = APIRouter(prefix="/v1/market", tags=["market"])


@router.get("/providers")
async def providers(services: MarketGatewayServices = Depends(get_market_services)) -> dict[str, object]:
    result = []
    for provider in services.providers.list():
        capability = provider.capabilities()
        result.append(
            {
                "provider_id": capability.provider_id,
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


@router.get("/bars")
async def bars(
    provider_id: str,
    instrument_id: str,
    timeframe: CanonicalTimeframe,
    adjustment: Adjustment = Adjustment.NONE,
    limit: int = Query(default=300, ge=1, le=500),
    include_forming: bool = False,
    cache_policy: CachePolicy = CachePolicy.CACHE_FIRST,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    result = await services.query_bars.execute(
        BarQuery(
            provider_id=provider_id,
            instrument_id=instrument_id,
            timeframe=timeframe,
            adjustment=adjustment,
            limit=limit,
            include_forming=include_forming,
            cache_policy=cache_policy,
        ),
        allow_refresh=cache_policy == CachePolicy.REFRESH,
    )
    return result.to_dict()


@router.get("/order-book")
async def order_book(
    provider_id: str,
    instrument_id: str,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    """Read the provider's current display-only order book for one instrument."""
    return (
        await services.query_order_book.execute(provider_id, instrument_id)
    ).to_dict()
