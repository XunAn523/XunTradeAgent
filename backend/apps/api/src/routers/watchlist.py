from __future__ import annotations

from pydantic import BaseModel, Field
from fastapi import APIRouter, Depends

from apps.api.src.dependencies import get_market_services
from apps.market_gateway.bootstrap import MarketGatewayServices
from platforms.data_hub.domain.watchlist import WatchlistMarketScope


router = APIRouter(prefix="/v1/watchlist", tags=["watchlist"])


class AddWatchlistItemRequest(BaseModel):
    instrument_id: str = Field(min_length=1, max_length=160)
    provider_id: str = Field(min_length=1, max_length=80)


class WatchlistGroupRequest(BaseModel):
    name: str = Field(min_length=1, max_length=40)


class CreateWatchlistGroupRequest(WatchlistGroupRequest):
    market_scope: WatchlistMarketScope


class SetWatchlistItemGroupRequest(BaseModel):
    group_id: str | None = Field(default=None, max_length=64)


@router.get("/groups")
async def list_watchlist_groups(
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    return {"groups": await services.watchlist.list_groups()}


@router.post("/groups")
async def create_watchlist_group(
    request: CreateWatchlistGroupRequest,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    group = await services.watchlist.create_group(request.name, request.market_scope)
    return {"group": group, "groups": await services.watchlist.list_groups()}


@router.patch("/groups/{group_id}")
async def rename_watchlist_group(
    group_id: str,
    request: WatchlistGroupRequest,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    group = await services.watchlist.rename_group(group_id, request.name)
    return {"group": group, "groups": await services.watchlist.list_groups()}


@router.delete("/groups/{group_id}")
async def delete_watchlist_group(
    group_id: str,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    return {"groups": await services.watchlist.delete_group(group_id)}


@router.get("/items")
async def list_watchlist_items(
    services: MarketGatewayServices = Depends(get_market_services),
    cache_only: bool = False,
) -> dict[str, object]:
    if not cache_only:
        await services.collector.request_watchlist_quotes()
    return {"items": await services.watchlist.list_items()}


@router.post("/items")
async def add_watchlist_item(
    request: AddWatchlistItemRequest,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    items = await services.watchlist.add_item(
        request.instrument_id,
        request.provider_id,
    )
    await services.collector.request_watchlist_quotes()
    return {
        "items": items
    }


@router.patch("/items/{instrument_id:path}")
async def set_watchlist_item_group(
    instrument_id: str,
    request: SetWatchlistItemGroupRequest,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    items = await services.watchlist.set_item_group(
        instrument_id,
        request.group_id,
    )
    await services.collector.request_watchlist_quotes()
    return {
        "items": items
    }


@router.delete("/items/{instrument_id:path}")
async def remove_watchlist_item(
    instrument_id: str,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    items = await services.watchlist.remove_item(instrument_id)
    await services.collector.request_watchlist_quotes()
    return {"items": items}
