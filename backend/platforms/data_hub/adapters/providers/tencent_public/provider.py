from __future__ import annotations

import asyncio
import json
import time
from datetime import date, datetime, timedelta, timezone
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
        CanonicalTimeframe.D1: "day",
        CanonicalTimeframe.MONTH1: "month",
    }

    def __init__(self) -> None:
        self._capabilities = ProviderCapabilities(
            provider_id=self.provider_id, status=ProviderStatus.ENABLED, source_kind=SourceKind.CRAWLER_HTTP,
            quality_tier=QualityTier.DISPLAY_ONLY, asset_classes=frozenset({AssetClass.EQUITY}),
            native_timeframes=frozenset(self._periods), derived_timeframes=frozenset(),
            provider_schema_version="tencent-us-kline-v2", supports_instrument_search=True,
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
        requested_limit = min(640, max(2, limit))
        start_date, end_date = self._date_range(timeframe, requested_limit, datetime.now(timezone.utc).date())
        # Tencent's US endpoint only returns a complete history when both the
        # exchange-qualified symbol (e.g. ``usAAPL.OQ``) and a date range are
        # supplied.  A bare ``usAAPL`` with empty dates can return just the
        # oldest and newest row, which must never reach the chart.
        param = f"{symbol},{period},{start_date.isoformat()},{end_date.isoformat()},{requested_limit},qfq"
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
        self._validate_series(rows, timeframe)
        now = datetime.now(timezone.utc)
        return ProviderBarPage(self.provider_id, self._capabilities.provider_schema_version, timeframe, rows, now, now, round((time.perf_counter() - started) * 1000), raw)

    @staticmethod
    def _date_range(timeframe: CanonicalTimeframe, limit: int, end_date: date) -> tuple[date, date]:
        if timeframe is CanonicalTimeframe.D1:
            # Three calendar days per bar covers weekends, US holidays and a
            # small buffer while keeping the public-web request bounded.
            lookback_days = min(3_650, max(30, limit * 3))
        elif timeframe is CanonicalTimeframe.MONTH1:
            lookback_days = min(10_950, max(93, (limit + 2) * 32))
        else:
            raise UpstreamSchemaInvalidError(f"Tencent public source does not support {timeframe.value}")
        return end_date - timedelta(days=lookback_days), end_date

    @staticmethod
    def _validate_series(rows: tuple[str, ...], timeframe: CanonicalTimeframe) -> None:
        """Reject the sparse fallback payload emitted for incomplete US symbols."""
        try:
            labels = [datetime.strptime(row.split(",", 1)[0], "%Y-%m-%d").date() for row in rows]
        except ValueError as exc:
            raise UpstreamSchemaInvalidError("Tencent public response has an unsupported K-line date") from exc
        if labels != sorted(labels):
            raise UpstreamSchemaInvalidError("Tencent public response is not chronologically ordered")
        if len(labels) < 2:
            raise UpstreamSchemaInvalidError("Tencent public response has too few K-line rows")
        span_days = (labels[-1] - labels[0]).days
        max_average_gap = 10 if timeframe is CanonicalTimeframe.D1 else 45
        if span_days > max_average_gap * len(labels):
            raise UpstreamSchemaInvalidError("Tencent public response is too sparse to render as a K-line series")
