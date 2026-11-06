from __future__ import annotations

from fastapi import Request

from apps.market_gateway.bootstrap import MarketGatewayServices
from apps.agent_service.bootstrap import AgentServices
from apps.trading_service.bootstrap import TradingServices
from apps.mvp_service.bootstrap import MvpServices
from apps.snapshot_service.bootstrap import SnapshotServices
from apps.strategy_service.bootstrap import StrategyAuthoringServices
from apps.factor_mining_service.bootstrap import FactorMiningServices


def get_market_services(request: Request) -> MarketGatewayServices:
    return request.app.state.market_services


def get_agent_services(request: Request) -> AgentServices:
    return request.app.state.agent_services


def get_trading_services(request: Request) -> TradingServices:
    return request.app.state.trading_services


def get_mvp_services(request: Request) -> MvpServices:
    return request.app.state.mvp_services


def get_snapshot_services(request: Request) -> SnapshotServices:
    return request.app.state.snapshot_services


def get_strategy_authoring_services(request: Request) -> StrategyAuthoringServices:
    return request.app.state.strategy_authoring_services


def get_factor_mining_services(request: Request) -> FactorMiningServices:
    return request.app.state.factor_mining_services


def get_runtime_operations(request:Request):
    return request.app.state.runtime_operations
