from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import quote
from urllib.request import Request, urlopen

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.provider_capability import ProviderCapabilities, ProviderStatus, QualityTier, SourceKind
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.domain.watchlist_quote import (
    WatchlistQuote,
    decimal_or_none,
    percent_change,
)
from platforms.data_hub.ports.market_data_provider import (
    ProviderBarPage,
    ProviderBarRequest,
    ProviderHealth,
    ProviderOrderBookLevel,
    ProviderOrderBookPage,
    ProviderOrderBookRequest,
)
from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamSchemaInvalidError


class TencentUsPublicProvider:
    """No-key public-web K-lines for US equities; display and research only."""

    provider_id = "tencent_us_public"
    _endpoint = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
    _quote_endpoint = "https://qt.gtimg.cn/q="
    _max_quote_symbols = 12
    # The public K-line endpoint caps one response at 640 rows.  Historical
    # completeness therefore comes from date-window pagination, not from
    # pretending a larger `count` parameter is honoured.
    _max_kline_page_size = 640
    _max_history_rows = 50_000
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
            supported_data_kinds=frozenset({
                MarketDataKind.BAR,
                MarketDataKind.QUOTE,
                MarketDataKind.ORDER_BOOK,
            }),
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

    async def fetch_watchlist_quotes(
        self, provider_symbols: tuple[str, ...]
    ) -> tuple[WatchlistQuote, ...]:
        if not provider_symbols or len(provider_symbols) > self._max_quote_symbols:
            raise ValueError(
                f"Tencent US watchlist requires 1-{self._max_quote_symbols} symbols"
            )
        return await asyncio.to_thread(self._fetch_watchlist_quotes_sync, provider_symbols)

    async def fetch_order_book(
        self, request: ProviderOrderBookRequest
    ) -> ProviderOrderBookPage:
        """Normalize Tencent's public US quote top-of-book into canonical L1."""

        return await asyncio.to_thread(self._fetch_order_book_sync, request.provider_symbol)

    def _fetch_order_book_sync(self, provider_symbol: str) -> ProviderOrderBookPage:
        quote_symbol = self._quote_symbol(provider_symbol)
        request = Request(
            f"{self._quote_endpoint}{quote(quote_symbol)}",
            headers={
                "Accept": "text/plain, */*",
                "Referer": "https://gu.qq.com/",
                "User-Agent": "Mozilla/5.0",
            },
        )
        started = time.perf_counter()
        try:
            with urlopen(request, timeout=6) as response:  # noqa: S310 - fixed endpoint
                raw = response.read(500_001)
        except OSError as exc:
            raise ProviderUnavailableError("Tencent public order-book request failed") from exc
        if len(raw) > 500_000:
            raise UpstreamSchemaInvalidError("Tencent public order-book response exceeds the configured size limit")
        try:
            body = raw.decode("gbk")
        except UnicodeDecodeError as exc:
            raise UpstreamSchemaInvalidError("Tencent public order-book response is not GBK text") from exc
        match = re.search(r'v_[^=]+="([^"]*)";', body)
        if match is None:
            raise UpstreamSchemaInvalidError("Tencent public order-book response has no quote payload")
        fields = match.group(1).split("~")
        now = datetime.now(timezone.utc)
        # The compact Tencent quote schema exposes bid one at 9/10 and ask
        # one at 19/20 for US symbols.  It is only a public L1 source, never
        # a synthetic five-level book.
        return ProviderOrderBookPage(
            provider_id=self.provider_id,
            provider_schema_version=f"{self._capabilities.provider_schema_version}:order-book-l1-v1",
            bids=self._top_level(fields, price_index=9, quantity_index=10),
            asks=self._top_level(fields, price_index=19, quantity_index=20),
            fetched_at=now,
            observed_at=now,
            provider_latency_ms=round((time.perf_counter() - started) * 1000),
            raw_response=body,
            last_price=_decimal_at(fields, 3),
        )

    def _fetch_watchlist_quotes_sync(
        self, provider_symbols: tuple[str, ...]
    ) -> tuple[WatchlistQuote, ...]:
        # Tencent's K-line API needs ``usNVDA.OQ``, while its compact quote
        # endpoint accepts the unqualified ``usNVDA`` ticker.
        quote_symbols = {self._quote_symbol(symbol): symbol for symbol in provider_symbols}
        request = Request(
            f"{self._quote_endpoint}{quote(','.join(quote_symbols), safe=',')}",
            headers={
                "Accept": "text/plain, */*",
                "Referer": "https://gu.qq.com/",
                "User-Agent": "Mozilla/5.0",
            },
        )
        try:
            with urlopen(request, timeout=6) as response:  # noqa: S310 - fixed endpoint
                raw = response.read(500_001)
        except OSError as exc:
            raise ProviderUnavailableError("Tencent public quote request failed") from exc
        if len(raw) > 500_000:
            raise UpstreamSchemaInvalidError("Tencent public quote response exceeds the configured size limit")
        try:
            body = raw.decode("gbk")
        except UnicodeDecodeError as exc:
            raise UpstreamSchemaInvalidError("Tencent public quote response is not GBK text") from exc
        observed_at = datetime.now(timezone.utc)
        payloads = {
            key: value
            for key, value in re.findall(r'v_([^=]+)="([^"]*)";', body)
            if value
        }
        quotes: dict[str, WatchlistQuote] = {}
        for quote_symbol, provider_symbol in quote_symbols.items():
            parsed_quote = self._watchlist_quote_from_payload(
                provider_symbol,
                quote_symbol,
                payloads.get(quote_symbol, ""),
                observed_at,
            )
            if parsed_quote is not None:
                quotes[provider_symbol] = parsed_quote
        return tuple(
            parsed_quote for provider_symbol in provider_symbols
            if (parsed_quote := quotes.get(provider_symbol)) is not None
        )

    @staticmethod
    def _quote_symbol(provider_symbol: str) -> str:
        normalized = provider_symbol.strip()
        return normalized.split(".", maxsplit=1)[0]

    @staticmethod
    def _top_level(
        fields: list[str], *, price_index: int, quantity_index: int
    ) -> tuple[ProviderOrderBookLevel, ...]:
        price = _decimal_at(fields, price_index)
        if price is None or price <= 0:
            return ()
        quantity = _decimal_at(fields, quantity_index)
        return (
            ProviderOrderBookLevel(
                level=1,
                price=price,
                quantity=quantity if quantity is not None and quantity >= 0 else None,
            ),
        )

    @staticmethod
    def _watchlist_quote_from_payload(
        provider_symbol: str,
        quote_symbol: str,
        payload: str,
        observed_at: datetime,
    ) -> WatchlistQuote | None:
        fields = payload.split("~")
        if len(fields) <= 38:
            return None
        symbol = fields[2].split(".", maxsplit=1)[0].strip() or quote_symbol.removeprefix("us")
        last = decimal_or_none(fields[3])
        previous_close = decimal_or_none(fields[4])
        change = decimal_or_none(fields[31])
        if change is None and last is not None and previous_close is not None:
            change = last - previous_close
        return WatchlistQuote(
            instrument_id=f"EQUITY:US.NASDAQ:{symbol}",
            provider_id=TencentUsPublicProvider.provider_id,
            provider_symbol=provider_symbol,
            venue_id="US.NASDAQ",
            symbol=symbol,
            display_name=fields[1].strip() or symbol,
            last=last,
            change=change,
            change_percent=decimal_or_none(fields[32]) or percent_change(change, previous_close),
            volume=decimal_or_none(fields[36]) or decimal_or_none(fields[6]),
            turnover=decimal_or_none(fields[37]),
            turnover_rate=None,
            previous_close=previous_close,
            observed_at=observed_at,
        )

    def _fetch_sync(self, symbol: str, period: str, timeframe: CanonicalTimeframe, limit: int) -> ProviderBarPage:
        requested_limit = min(self._max_history_rows, max(2, limit))
        started = time.perf_counter()
        end_date = datetime.now(timezone.utc).date()
        rows_by_label: dict[str, str] = {}
        raw_pages: list[str] = []
        history_complete = False

        while len(rows_by_label) < requested_limit:
            page_size = min(self._max_kline_page_size, requested_limit - len(rows_by_label))
            page_rows, raw = self._fetch_page(symbol, period, timeframe, page_size, end_date)
            raw_pages.append(raw)
            if len(page_rows) >= 2:
                self._validate_series(page_rows, timeframe)
            before_count = len(rows_by_label)
            rows_by_label.update({row.split(",", 1)[0]: row for row in page_rows})
            if len(page_rows) < page_size:
                # A short dated page is the source's explicit beginning of
                # available history for this symbol/timeframe.
                history_complete = True
                break
            if len(rows_by_label) == before_count:
                raise UpstreamSchemaInvalidError("Tencent public history pagination did not advance")
            try:
                earliest_label = min(rows_by_label)
                earliest_date = datetime.strptime(earliest_label, "%Y-%m-%d").date()
            except ValueError as exc:
                raise UpstreamSchemaInvalidError("Tencent public response has an unsupported K-line date") from exc
            if earliest_date >= end_date:
                raise UpstreamSchemaInvalidError("Tencent public history pagination did not move backward")
            end_date = earliest_date - timedelta(days=1)

        rows = tuple(row for _, row in sorted(rows_by_label.items()))[-requested_limit:]
        if not rows:
            raise UpstreamSchemaInvalidError("Tencent public response has no usable K-line rows")
        self._validate_series(rows, timeframe)
        now = datetime.now(timezone.utc)
        return ProviderBarPage(
            self.provider_id,
            self._capabilities.provider_schema_version,
            timeframe,
            rows,
            now,
            now,
            round((time.perf_counter() - started) * 1000),
            "\n".join(raw_pages),
            history_complete=history_complete,
        )

    def _fetch_page(
        self,
        symbol: str,
        period: str,
        timeframe: CanonicalTimeframe,
        page_size: int,
        end_date: date,
    ) -> tuple[tuple[str, ...], str]:
        start_date, end_date = self._date_range(timeframe, page_size, end_date)
        # Tencent's US endpoint only returns a complete contiguous page when
        # both the exchange-qualified symbol (e.g. ``usAAPL.OQ``) and a date
        # range are supplied.  A bare ``usAAPL`` with empty dates can return
        # just the oldest and newest row, which must never reach the chart.
        param = f"{symbol},{period},{start_date.isoformat()},{end_date.isoformat()},{page_size},qfq"
        request = Request(f"{self._endpoint}?param={quote(param, safe=',')}", headers={"Accept": "application/json", "Referer": "https://gu.qq.com/", "User-Agent": "Mozilla/5.0"})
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
        return rows, raw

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


def _decimal_at(fields: list[str], index: int) -> Decimal | None:
    if index >= len(fields):
        return None
    try:
        value = fields[index].strip()
        return Decimal(value) if value else None
    except (InvalidOperation, ValueError):
        return None
