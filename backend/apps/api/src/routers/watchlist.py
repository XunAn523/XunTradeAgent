from __future__ import annotations

from pydantic import BaseModel, Field
from fastapi import APIRouter, Depends

from apps.api.src.dependencies import get_market_services
from apps.market_gateway.bootstrap import MarketGatewayServices


router = APIRouter(prefix="/v1/watchlist", tags=["watchlist"])


class AddWatchlistItemRequest(BaseModel):
    instrument_id: str = Field(min_length=1, max_length=160)
    provider_id: str = Field(min_length=1, max_length=80)


@router.get("/items")
async def list_watchlist_items(
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    return {"items": await services.watchlist.list_items()}


@router.post("/items")
async def add_watchlist_item(
    request: AddWatchlistItemRequest,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    return {
        "items": await services.watchlist.add_item(
            request.instrument_id,
            request.provider_id,
        )
    }


@router.delete("/items/{instrument_id:path}")
async def remove_watchlist_item(
    instrument_id: str,
    services: MarketGatewayServices = Depends(get_market_services),
) -> dict[str, object]:
    return {"items": await services.watchlist.remove_item(instrument_id)}
