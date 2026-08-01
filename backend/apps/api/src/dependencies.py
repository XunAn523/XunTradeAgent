from __future__ import annotations

from fastapi import Request

from apps.market_gateway.bootstrap import MarketGatewayServices


def get_market_services(request: Request) -> MarketGatewayServices:
    return request.app.state.market_services
