from __future__ import annotations

from datetime import datetime, timezone

from platforms.data_hub.adapters.providers.eastmoney_public.capabilities import eastmoney_capabilities
from platforms.data_hub.adapters.providers.eastmoney_public.client import EastMoneyHttpClient
from platforms.data_hub.adapters.providers.eastmoney_public.watchlist import (
    AshareWatchlistQuote,
    EastMoneyWatchlistClient,
)
from platforms.data_hub.domain.market_query import Adjustment
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.factories.timeframe_mapping_factory import TimeframeMappingFactory
from platforms.data_hub.ports.market_data_provider import ProviderBarPage, ProviderBarRequest, ProviderHealth
from platforms.shared.kernel.errors import HistoryRangeNotAvailableError, UpstreamSchemaInvalidError


class EastMoneyProvider:
    provider_id = "eastmoney_public"

    def __init__(
        self,
        client: EastMoneyHttpClient,
        timeframe_mapping: TimeframeMappingFactory,
        watchlist_client: EastMoneyWatchlistClient | None = None,
    ) -> None:
        self._client = client
        self._watchlist_client = watchlist_client or EastMoneyWatchlistClient()
        self._timeframe_mapping = timeframe_mapping
        self._capabilities = eastmoney_capabilities()

    def capabilities(self):
        return self._capabilities

    async def health(self) -> ProviderHealth:
        return ProviderHealth(
            provider_id=self.provider_id,
            available=True,
            checked_at=datetime.now(timezone.utc),
            message="configured",
        )

    async def fetch_bars(self, request: ProviderBarRequest) -> ProviderBarPage:
        if request.limit > 500:
            raise HistoryRangeNotAvailableError("EastMoney request limit must not exceed 500")
        klt = self._timeframe_mapping.resolve_provider_timeframe(self.provider_id, request.timeframe)
        response = await self._client.fetch_kline(
            {
                "secid": request.provider_symbol,
                "fields1": "f1,f2,f3,f4,f5,f6",
                "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
                "klt": klt,
                "fqt": self._adjustment_value(request.adjustment),
                "beg": "0",
                "end": "20500101",
                "lmt": str(max(5, request.limit)),
            }
        )
        data = response.payload.get("data") or {}
        rows = data.get("klines")
        if not isinstance(rows, list) or not all(isinstance(row, str) for row in rows):
            raise UpstreamSchemaInvalidError("EastMoney response does not contain data.klines")
        page = ProviderBarPage(
            provider_id=self.provider_id,
            provider_schema_version=self._capabilities.provider_schema_version,
            canonical_timeframe=request.timeframe,
            rows=tuple(rows),
            fetched_at=datetime.now(timezone.utc),
            observed_at=datetime.now(timezone.utc),
            provider_latency_ms=response.latency_ms,
            raw_response=response.raw_response,
        )
        return page

    async def fetch_watchlist_quotes(
        self, provider_symbols: tuple[str, ...]
    ) -> tuple[AshareWatchlistQuote, ...]:
        return await self._watchlist_client.fetch(provider_symbols)

    @staticmethod
    def _adjustment_value(adjustment: Adjustment) -> str:
        return {
            Adjustment.NONE: "0",
            Adjustment.FORWARD: "1",
            Adjustment.BACKWARD: "2",
        }[adjustment]
