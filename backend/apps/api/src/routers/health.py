from fastapi import APIRouter, Depends

from apps.api.src.dependencies import get_market_services
from apps.api.src.dependencies import get_runtime_operations
from apps.market_gateway.bootstrap import MarketGatewayServices
from fastapi.responses import JSONResponse


router = APIRouter(tags=["health"])


@router.get("/healthz")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def ready(services: MarketGatewayServices = Depends(get_market_services),operations=Depends(get_runtime_operations)):
    result=await operations.status()
    result.update({
        "providers": [provider.provider_id for provider in services.providers.list()],
        "catalog_backend": services.catalog_backend,
        "watchlist_backend": services.watchlist_backend,
    })
    return JSONResponse(result,status_code=200 if result['status']=='ready' else 503)
