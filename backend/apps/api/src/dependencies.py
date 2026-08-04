from __future__ import annotations

from fastapi import Request

from apps.market_gateway.bootstrap import MarketGatewayServices
from apps.agent_service.bootstrap import AgentServices


def get_market_services(request: Request) -> MarketGatewayServices:
    return request.app.state.market_services


def get_agent_services(request: Request) -> AgentServices:
    return request.app.state.agent_services
