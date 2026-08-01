from __future__ import annotations

from platforms.data_hub.ports.market_data_provider import MarketDataProvider
from platforms.shared.kernel.errors import ProviderNotEnabledError


class DataSourceFactory:
    def __init__(self, providers: list[MarketDataProvider]) -> None:
        self._providers: dict[str, MarketDataProvider] = {}
        for provider in providers:
            if provider.provider_id in self._providers:
                raise ValueError(f"duplicate provider registration: {provider.provider_id}")
            self._providers[provider.provider_id] = provider

    def create(self, provider_id: str) -> MarketDataProvider:
        provider = self._providers.get(provider_id)
        if provider is None:
            raise ProviderNotEnabledError(f"Provider '{provider_id}' is not enabled")
        return provider

    def list(self) -> tuple[MarketDataProvider, ...]:
        return tuple(self._providers.values())
