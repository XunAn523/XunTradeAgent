from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from apps.api.src.config import ApiSettings
from apps.api.src.routers.health import router as health_router
from apps.api.src.routers.metrics import router as metrics_router
from apps.api.src.routers.agent import router as agent_router
from apps.api.src.routers.market import router as market_router
from apps.api.src.routers.watchlist import router as watchlist_router
from apps.api.src.routers.trading import router as trading_router
from apps.api.src.routers.snapshots import router as snapshots_router
from apps.agent_service.bootstrap import build_agent_services
from apps.market_gateway.bootstrap import build_services
from apps.trading_service.bootstrap import build_trading_services
from apps.mvp_service.bootstrap import build_mvp_services
from apps.snapshot_service.bootstrap import build_snapshot_services
from apps.factor_mining_service.bootstrap import build_factor_mining_services
from apps.strategy_service.bootstrap import build_strategy_authoring_services
from apps.api.src.routers.mvp import router as mvp_router
from apps.api.src.routers.strategy_authoring import router as strategy_authoring_router
from apps.api.src.routers.factor_mining import router as factor_mining_router
from apps.api.src.routers.backtests import router as backtests_router
from apps.backtest_service.bootstrap import build_backtest_repository
from apps.operations_service.bootstrap import RuntimeOperations
from apps.api.src.routers.operations import router as operations_router
from apps.api.src.routers.paper_strategies import router as paper_strategies_router
from platforms.shared.kernel.errors import DataHubError


def create_app() -> FastAPI:
    settings = ApiSettings.from_environment()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.runtime_operations=RuntimeOperations()
        app.state.market_services = build_services()
        await app.state.market_services.collector.start()
        app.state.agent_services = build_agent_services(app.state.market_services)
        app.state.trading_services = build_trading_services()
        app.state.mvp_services = build_mvp_services(app.state.market_services)
        app.state.snapshot_services = build_snapshot_services(app.state.market_services)
        app.state.factor_mining_services = build_factor_mining_services(app.state.snapshot_services.snapshots)
        app.state.strategy_authoring_services = build_strategy_authoring_services(app.state.snapshot_services.snapshots,
            app.state.factor_mining_services.library)
        app.state.backtest_repository = build_backtest_repository()
        try:
            yield
        finally:
            await app.state.runtime_operations.close()
            if app.state.backtest_repository is not None:
                await app.state.backtest_repository.close()
            await app.state.factor_mining_services.close()
            await app.state.strategy_authoring_services.close()
            await app.state.mvp_services.close()
            await app.state.snapshot_services.close()
            await app.state.trading_services.close()
            await app.state.agent_services.close()
            await app.state.market_services.close()

    app = FastAPI(title=settings.title, version=settings.version, lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.cors_origins),
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        # Command endpoints are idempotent.  This header must be explicitly
        # allowed so the browser's CORS preflight cannot silently turn the
        # durable Paper / factor / backtest paths into a fake front-end error.
        allow_headers=["Accept", "Content-Type", "X-Request-ID", "Idempotency-Key"],
        max_age=600,
    )

    @app.exception_handler(DataHubError)
    async def handle_data_hub_error(_: Request, error: DataHubError) -> JSONResponse:
        return JSONResponse(
            status_code=error.status_code,
            content={"error": {"code": error.code, "message": str(error), "details": error.details}},
        )

    app.include_router(health_router)
    app.include_router(metrics_router)
    app.include_router(agent_router)
    app.include_router(market_router)
    app.include_router(watchlist_router)
    app.include_router(trading_router)
    app.include_router(snapshots_router)
    app.include_router(mvp_router)
    app.include_router(strategy_authoring_router)
    app.include_router(factor_mining_router)
    app.include_router(backtests_router)
    app.include_router(operations_router)
    app.include_router(paper_strategies_router)
    return app


app = create_app()
