"""Read a small, selectable A-share quote strip for the market page."""

from __future__ import annotations

from typing import Awaitable, Callable, cast

from platforms.data_hub.adapters.providers.eastmoney_public.watchlist import AshareWatchlistQuote
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.shared.kernel.errors import ProviderNotEnabledError


# This is an MVP default selection, not a market-ranking claim. Every display
# field is fetched live from the provider; only the user's initial symbols are
# configured here. A persisted per-user watchlist will replace this list later.
DEFAULT_A_SHARE_WATCHLIST = (
    "1.600519",
    "0.000001",
    "1.688449",
    "0.300750",
    "1.601318",
    "0.002594",
    "1.600036",
    "0.601899",
)


class QueryAShareWatchlist:
    def __init__(self, providers: DataSourceFactory) -> None:
        self._providers = providers

    async def execute(self, provider_id: str) -> list[dict[str, str | None]]:
        provider = self._providers.create(provider_id)
        fetch_quotes = getattr(provider, "fetch_watchlist_quotes", None)
        if not callable(fetch_quotes):
            raise ProviderNotEnabledError(
                f"Provider '{provider_id}' does not support watchlist quotes"
            )
        quotes = await cast(
            Callable[[tuple[str, ...]], Awaitable[tuple[AshareWatchlistQuote, ...]]], fetch_quotes
        )(DEFAULT_A_SHARE_WATCHLIST)
        return [quote.to_dict() for quote in quotes]
