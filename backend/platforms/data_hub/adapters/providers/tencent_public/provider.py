from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote
from urllib.request import Request, urlopen

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.provider_capability import ProviderCapabilities, ProviderStatus, QualityTier, SourceKind
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.market_data_provider import ProviderBarPage, ProviderBarRequest, ProviderHealth
from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamSchemaInvalidError


class TencentUsPublicProvider:
    """No-key public-web K-lines for US equities; display and research only."""

    provider_id = "tencent_us_public"
    _endpoint = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
    _periods = {
        CanonicalTimeframe.M1: "m1", CanonicalTimeframe.M5: "m5", CanonicalTimeframe.M15: "m15",
        CanonicalTimeframe.M30: "m30", CanonicalTimeframe.H1: "m60", CanonicalTimeframe.D1: "day",
        CanonicalTimeframe.MONTH1: "month",
    }

    def __init__(self) -> None:
        self._capabilities = ProviderCapabilities(
            provider_id=self.provider_id, status=ProviderStatus.ENABLED, source_kind=SourceKind.CRAWLER_HTTP,
            quality_tier=QualityTier.DISPLAY_ONLY, asset_classes=frozenset({AssetClass.EQUITY}),
            native_timeframes=frozenset(self._periods), derived_timeframes=frozenset(),
            provider_schema_version="tencent-us-kline-v1", supports_instrument_search=True,
        )

    def capabilities(self) -> ProviderCapabilities:
        return self._capabilities

    async def health(self) -> ProviderHealth:
        return ProviderHealth(self.provider_id, True, datetime.now(timezone.utc), "public-web adapter configured")

    async def fetch_bars(self, request: ProviderBarRequest) -> ProviderBarPage:
        period = self._periods.get(request.timeframe)
        if period is None:
            raise UpstreamSchemaInvalidError(f"Tencent public source does not support {request.timeframe.value}")
        return await asyncio.to_thread(self._fetch_sync, request.provider_symbol, period, request.timeframe, request.limit)

    def _fetch_sync(self, symbol: str, period: str, timeframe: CanonicalTimeframe, limit: int) -> ProviderBarPage:
        param = f"{symbol},{period},,,{min(500, max(5, limit))},qfq"
        request = Request(f"{self._endpoint}?param={quote(param, safe=',')}", headers={"Accept": "application/json", "Referer": "https://gu.qq.com/", "User-Agent": "Mozilla/5.0"})
        started = time.perf_counter()
        try:
            with urlopen(request, timeout=6) as response:  # noqa: S310 - fixed endpoint
                raw = response.read(2_500_001).decode("utf-8")
        except OSError as exc:
            raise ProviderUnavailableError("Tencent public K-line request failed") from exc
        if len(raw) > 2_500_000:
            raise UpstreamSchemaInvalidError("Tencent public response exceeds the configured size limit")
        try:
            payload: dict[str, Any] = json.loads(raw)
            data = payload["data"][symbol][period]
        except (KeyError, TypeError, json.JSONDecodeError) as exc:
            raise UpstreamSchemaInvalidError("Tencent public response schema changed or symbol is unavailable") from exc
        if not isinstance(data, list):
            raise UpstreamSchemaInvalidError("Tencent public response has no K-line list")
        rows = tuple(
            ",".join(str(value) for value in (row[0], row[1], row[2], row[3], row[4], row[5] if len(row) > 5 else "", ""))
            for row in data if isinstance(row, list) and len(row) >= 5
        )
        if not rows:
            raise UpstreamSchemaInvalidError("Tencent public response has no usable K-line rows")
        now = datetime.now(timezone.utc)
        return ProviderBarPage(self.provider_id, self._capabilities.provider_schema_version, timeframe, rows, now, now, round((time.perf_counter() - started) * 1000), raw)
