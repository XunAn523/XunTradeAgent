from __future__ import annotations

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository
from platforms.shared.kernel.errors import ProviderNotEnabledError
from platforms.shared.adapters.cache import RedisJsonCache


class SearchCatalogInstruments:
    def __init__(self, catalog: InstrumentCatalogRepository, providers: DataSourceFactory) -> None:
        self._catalog = catalog
        self._providers = providers
        self._cache=RedisJsonCache.configured('instrument-search-results')

    async def execute(
        self,
        provider_id: str,
        query: str,
        asset_class: AssetClass | None = None,
    ) -> list[dict[str, object]]:
        provider = self._providers.create(provider_id)
        capability = provider.capabilities()
        if capability.status.value != "ENABLED":
            raise ProviderNotEnabledError(f"Provider '{provider_id}' is not enabled")
        identity={'provider':provider_id,'query':query.strip().casefold(),'asset_class':asset_class,'schema':'catalog-v1'}
        if self._cache is not None:
            cached=await self._cache.get(identity)
            if cached is not None:return cached
        instruments = await self._catalog.search(query, provider_id, asset_class)
        result = [
            {
                "instrument_id": instrument.instrument_id,
                "asset_class": instrument.asset_class.value,
                "venue_id": instrument.venue_id,
                "symbol": instrument.symbol,
                "display_name": instrument.display_name,
                "quote_currency": instrument.quote_currency,
                "volume_unit": instrument.volume_unit,
                "native_timeframes": [value.value for value in sorted(capability.native_timeframes)],
                "derived_timeframes": [value.value for value in sorted(capability.derived_timeframes)],
            }
            for instrument in instruments
        ]
        if self._cache is not None:await self._cache.set(identity,result,30)
        return result

    async def close(self):
        if self._cache is not None:await self._cache.close()
