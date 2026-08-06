from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.provider_capability import ProviderCapabilities, ProviderStatus, QualityTier, SourceKind
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.market_data_provider import ProviderBarPage, ProviderBarRequest, ProviderHealth
from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamSchemaInvalidError


class SinaPublicProvider:
    """No-key public-web K-lines for FX spot and Chinese futures.

    This adapter deliberately does not treat public webpage data as execution
    quality.  It is bounded, rate-limited by the shared market service, cached,
    and tagged DISPLAY_ONLY in the Provider capability response.
    """

    provider_id = "sina_public"
    _minute_scales = {
        CanonicalTimeframe.M1: "1", CanonicalTimeframe.M5: "5", CanonicalTimeframe.M15: "15",
        CanonicalTimeframe.M30: "30", CanonicalTimeframe.H1: "60",
    }

    def __init__(self) -> None:
        self._capabilities = ProviderCapabilities(
            provider_id=self.provider_id, status=ProviderStatus.ENABLED, source_kind=SourceKind.CRAWLER_HTTP,
            quality_tier=QualityTier.DISPLAY_ONLY, asset_classes=frozenset({AssetClass.FUTURE, AssetClass.FX_SPOT}),
            native_timeframes=frozenset({*self._minute_scales, CanonicalTimeframe.D1}), derived_timeframes=frozenset(),
            provider_schema_version="sina-public-kline-v2", supports_instrument_search=True,
        )

    def capabilities(self) -> ProviderCapabilities:
        return self._capabilities

    async def health(self) -> ProviderHealth:
        return ProviderHealth(self.provider_id, True, datetime.now(timezone.utc), "public-web adapter configured")

    async def fetch_bars(self, request: ProviderBarRequest) -> ProviderBarPage:
        if request.timeframe not in self._capabilities.native_timeframes:
            raise UpstreamSchemaInvalidError(f"Sina public source does not support {request.timeframe.value}")
        if request.provider_symbol.startswith("fx_s"):
            return await asyncio.to_thread(self._fetch_fx, request.provider_symbol, request.timeframe, request.limit)
        return await asyncio.to_thread(self._fetch_future, request.provider_symbol, request.timeframe, request.limit)

    def _fetch_fx(self, symbol: str, timeframe: CanonicalTimeframe, limit: int) -> ProviderBarPage:
        if timeframe is CanonicalTimeframe.D1:
            raw, raw_response, latency_ms = self._get_json("https://vip.stock.finance.sina.com.cn/forex/api/json.php/NewForexService.getDayKLine", {"symbol": symbol, "datalen": str(min(500, max(5, limit)))})
            if not isinstance(raw, str):
                raise UpstreamSchemaInvalidError("Sina FX daily response has an invalid schema")
            rows = []
            for item in raw.split("|"):
                fields = [part.strip() for part in item.split(",")]
                if len(fields) >= 5 and fields[0]:
                    # Sina FX daily rows are ``date, open, low, high, close``.
                    # The canonical bridge expects ``date, open, close, high, low``.
                    rows.append(",".join((fields[0], fields[1], fields[4], fields[3], fields[2], "", "")))
        else:
            raw, raw_response, latency_ms = self._get_json("https://vip.stock.finance.sina.com.cn/forex/api/json.php/NewForexService.getMinKline", {"symbol": symbol, "scale": self._minute_scales[timeframe], "datalen": str(min(500, max(5, limit)))})
            rows = [self._row_from_mapping(item, fx=True) for item in raw if isinstance(raw, list) and isinstance(item, dict)]
        return self._page(timeframe, rows, raw_response, latency_ms)

    def _fetch_future(self, symbol: str, timeframe: CanonicalTimeframe, limit: int) -> ProviderBarPage:
        service = "InnerFuturesNewService.getDailyKLine" if timeframe is CanonicalTimeframe.D1 else "InnerFuturesNewService.getFewMinLine"
        params = {"symbol": symbol}
        if timeframe is not CanonicalTimeframe.D1:
            params["type"] = self._minute_scales[timeframe]
        raw, raw_response, latency_ms = self._get_json(f"https://stock2.finance.sina.com.cn/futures/api/json.php/{service}", params)
        rows = [self._row_from_mapping(item, fx=False) for item in raw if isinstance(raw, list) and isinstance(item, dict)]
        return self._page(timeframe, rows[-limit:], raw_response, latency_ms)

    @staticmethod
    def _row_from_mapping(item: dict[str, Any], *, fx: bool) -> str:
        try:
            label, open_price, close_price, high_price, low_price = (str(item[key]) for key in ("d", "o", "c", "h", "l"))
        except KeyError as exc:
            raise UpstreamSchemaInvalidError("Sina public K-line response misses OHLC fields") from exc
        volume = "" if fx else str(item.get("v", ""))
        return ",".join((label, open_price, close_price, high_price, low_price, volume, ""))

    def _get_json(self, endpoint: str, params: dict[str, str]) -> tuple[Any, str, int]:
        request = Request(f"{endpoint}?{urlencode(params)}", headers={"Accept": "application/json, text/plain, */*", "Referer": "https://finance.sina.com.cn/", "User-Agent": "Mozilla/5.0"})
        started = time.perf_counter()
        try:
            with urlopen(request, timeout=6) as response:  # noqa: S310 - fixed HTTPS endpoint
                body = response.read(2_500_001)
        except OSError as exc:
            raise ProviderUnavailableError("Sina public K-line request failed") from exc
        if len(body) > 2_500_000:
            raise UpstreamSchemaInvalidError("Sina public response exceeds the configured size limit")
        try:
            latency_ms = round((time.perf_counter() - started) * 1000)
            raw_response = body.decode("utf-8")
            return json.loads(raw_response), raw_response, latency_ms
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise UpstreamSchemaInvalidError("Sina public response is not valid JSON") from exc

    def _page(self, timeframe: CanonicalTimeframe, rows: list[str], raw_response: str, latency_ms: int) -> ProviderBarPage:
        if not rows:
            raise UpstreamSchemaInvalidError("Sina public response has no usable K-line rows")
        now = datetime.now(timezone.utc)
        return ProviderBarPage(self.provider_id, self._capabilities.provider_schema_version, timeframe, tuple(rows), now, now, latency_ms, raw_response)
