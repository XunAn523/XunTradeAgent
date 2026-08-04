from fastapi import APIRouter, Depends

from apps.api.src.dependencies import get_market_services
from apps.market_gateway.bootstrap import MarketGatewayServices


router = APIRouter(tags=["health"])


@router.get("/healthz")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def ready(services: MarketGatewayServices = Depends(get_market_services)) -> dict[str, object]:
    return {
        "status": "ready",
        "providers": [provider.provider_id for provider in services.providers.list()],
        "catalog_backend": services.catalog_backend,
        "watchlist_backend": services.watchlist_backend,
    }
