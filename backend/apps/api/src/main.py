from __future__ import annotations

from contextlib import AsyncExitStack, asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from apps.api.src.config import ApiSettings
from apps.api.src.routers.health import router as health_router
from apps.api.src.routers.metrics import router as metrics_router
from apps.api.src.routers.agent import router as agent_router
from apps.api.src.routers.market import router as market_router
from apps.api.src.routers.chat import router as chat_router
from platforms.agent_trading_hub.adapters.repositories.chat_history import ChatHistory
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
from apps.api.src.routers.analytics import router as analytics_router
from platforms.shared.kernel.errors import DataHubError
from apps.workflow_service.bootstrap import build_workflow_repository
from apps.api.src.routers.workflows import router as workflows_router
from apps.api.src.routers.pa_workflows import router as pa_workflows_router


def create_app() -> FastAPI:
    settings = ApiSettings.from_environment()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with AsyncExitStack() as resources:
            def own(name, service):
                setattr(app.state, name, service)
                if service is not None:
                    resources.push_async_callback(service.close)
                return service

            own('runtime_operations', RuntimeOperations())
            from platforms.shared.runtime.database import resolve_database_url
            chat_url = resolve_database_url(required=False)
            own("chat_history", ChatHistory(chat_url) if chat_url else None)
            market = own('market_services', build_services())
            await market.collector.start()
            own('agent_services', build_agent_services(market))
            own('trading_services', build_trading_services())
            own('mvp_services', build_mvp_services(market))
            snapshots = own('snapshot_services', build_snapshot_services(market))
            factors = own('factor_mining_services', build_factor_mining_services(snapshots.snapshots))
            own('strategy_authoring_services', build_strategy_authoring_services(snapshots.snapshots, factors.library))
            own('backtest_repository', build_backtest_repository())
            own('workflow_repository', build_workflow_repository())
            from apps.pa_service.bootstrap import enabled as pa_enabled
            from platforms.workflow_hub.application.pa_inputs import PAInputs
            own('pa_inputs',PAInputs(resolve_database_url(),snapshots.snapshots) if pa_enabled() else None)
            yield

    app = FastAPI(title=settings.title, version=settings.version, lifespan=lifespan)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.cors_origins),
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        # Command endpoints are idempotent.  This header must be explicitly
        # allowed so the browser's CORS preflight cannot silently turn the
        # durable Paper / factor / backtest paths into a fake front-end error.
        allow_headers=["Accept", "Content-Type", "X-Request-ID", "Idempotency-Key", "X-Chat-Browser", "If-Match"],
        max_age=600,
    )

    @app.exception_handler(DataHubError)
    async def handle_data_hub_error(_: Request, error: DataHubError) -> JSONResponse:
        return JSONResponse(
            status_code=error.status_code,
            content={"error": {"code": error.code, "message": str(error), "details": error.details}},
        )

    app.include_router(health_router)
    app.include_router(workflows_router)
    app.include_router(pa_workflows_router)
    app.include_router(metrics_router)
    app.include_router(agent_router)
    app.include_router(market_router)
    app.include_router(chat_router)
    app.include_router(watchlist_router)
    app.include_router(trading_router)
    app.include_router(snapshots_router)
    app.include_router(mvp_router)
    app.include_router(strategy_authoring_router)
    app.include_router(factor_mining_router)
    app.include_router(backtests_router)
    app.include_router(operations_router)
    app.include_router(paper_strategies_router)
    app.include_router(analytics_router)
    return app


app = create_app()
