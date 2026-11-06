"""Prometheus scrape endpoint for platform health and delivery lag."""

from __future__ import annotations

from fastapi import APIRouter, Response,Depends
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from apps.api.src.dependencies import get_runtime_operations
from apps.operations_service.metrics import runtime_metrics


router = APIRouter(tags=["observability"])


@router.get("/metrics", include_in_schema=False)
async def metrics(operations=Depends(get_runtime_operations)) -> Response:
    return Response(content=generate_latest()+runtime_metrics(await operations.status()), media_type=CONTENT_TYPE_LATEST)
