from __future__ import annotations

from dataclasses import dataclass

from apps.market_gateway.bootstrap import MarketGatewayServices
from platforms.factor_hub.application.mvp_research_service import MvpResearchService


@dataclass(frozen=True, slots=True)
class MvpServices:
    research: MvpResearchService


def build_mvp_services(market: MarketGatewayServices) -> MvpServices:
    return MvpServices(research=MvpResearchService(market.query_bars, market.collector))
