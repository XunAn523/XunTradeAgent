"""The API owns a queue client; calculation runs in the independent worker."""
from apps.mvp_service.config import MvpResearchSettings
from platforms.trading_hub.adapters.backtest_repository import BacktestRepository


def build_backtest_repository():
    settings = MvpResearchSettings.from_environment()
    return BacktestRepository(settings.database_url) if settings.backend == "postgres" else None
