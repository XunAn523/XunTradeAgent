from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import urlencode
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
    _quote_endpoint = "https://hq.sinajs.cn/list="
    _max_quote_symbols = 12
    _cffex_symbols = frozenset({"IF0", "IC0", "IH0"})

    def __init__(self) -> None:
        self._capabilities = ProviderCapabilities(
            provider_id=self.provider_id, status=ProviderStatus.ENABLED, source_kind=SourceKind.CRAWLER_HTTP,
            quality_tier=QualityTier.DISPLAY_ONLY, asset_classes=frozenset({AssetClass.FUTURE, AssetClass.FX_SPOT}),
            native_timeframes=frozenset({*self._minute_scales, CanonicalTimeframe.D1}), derived_timeframes=frozenset(),
            provider_schema_version="sina-public-kline-v2", supports_instrument_search=True,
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
        if request.timeframe not in self._capabilities.native_timeframes:
            raise UpstreamSchemaInvalidError(f"Sina public source does not support {request.timeframe.value}")
        if request.provider_symbol.startswith("fx_s"):
            return await asyncio.to_thread(self._fetch_fx, request.provider_symbol, request.timeframe, request.limit)
        return await asyncio.to_thread(self._fetch_future, request.provider_symbol, request.timeframe, request.limit)

    async def fetch_watchlist_quotes(
        self, provider_symbols: tuple[str, ...]
    ) -> tuple[WatchlistQuote, ...]:
        if not provider_symbols or len(provider_symbols) > self._max_quote_symbols:
            raise ValueError(
                f"Sina public watchlist requires 1-{self._max_quote_symbols} symbols"
            )
        return await asyncio.to_thread(self._fetch_watchlist_quotes_sync, provider_symbols)

    async def fetch_order_book(
        self, request: ProviderOrderBookRequest
    ) -> ProviderOrderBookPage:
        """Convert Sina's public FX/futures bid-ask quote into canonical L1."""

        return await asyncio.to_thread(self._fetch_order_book_sync, request.provider_symbol)

    def _fetch_order_book_sync(self, provider_symbol: str) -> ProviderOrderBookPage:
        request_symbol = self._quote_symbol(provider_symbol)
        request = Request(
            f"{self._quote_endpoint}{request_symbol}",
            headers={
                "Accept": "text/javascript, */*; q=0.01",
                "Accept-Language": "zh-CN,zh;q=0.9",
                "Referer": "https://finance.sina.com.cn/",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
            },
        )
        started = time.perf_counter()
        try:
            with urlopen(request, timeout=6) as response:  # noqa: S310 - fixed endpoint
                raw = response.read(500_001)
        except OSError as exc:
            raise ProviderUnavailableError("Sina public order-book request failed") from exc
        if len(raw) > 500_000:
            raise UpstreamSchemaInvalidError("Sina public order-book response exceeds the configured size limit")
        try:
            body = raw.decode("gbk")
        except UnicodeDecodeError as exc:
            raise UpstreamSchemaInvalidError("Sina public order-book response is not GBK text") from exc
        match = re.search(r'var hq_str_[^=]+="([^"]*)";', body)
        if match is None:
            raise UpstreamSchemaInvalidError("Sina public order-book response has no quote payload")
        fields = [field.strip() for field in match.group(1).split(",")]
        if provider_symbol.startswith("fx_s"):
            # The public FX quote supplies bid/ask prices but no resting size.
            bids = self._top_level(fields, price_index=1, quantity_index=None)
            asks = self._top_level(fields, price_index=2, quantity_index=None)
            last_price = _decimal_at(fields, 8) or _decimal_at(fields, 1)
        elif provider_symbol.upper() in self._cffex_symbols:
            # CFFEX compact quote layout keeps bid one at 7/8 and ask one at
            # 16/17.  A zero queue is preserved as a real reported value.
            bids = self._top_level(fields, price_index=7, quantity_index=8)
            asks = self._top_level(fields, price_index=16, quantity_index=17)
            last_price = _decimal_at(fields, 3)
        else:
            # Domestic commodity futures: buy one 6/11, sell one 7/12.
            bids = self._top_level(fields, price_index=6, quantity_index=11)
            asks = self._top_level(fields, price_index=7, quantity_index=12)
            last_price = _decimal_at(fields, 5)
        now = datetime.now(timezone.utc)
        return ProviderOrderBookPage(
            provider_id=self.provider_id,
            provider_schema_version=f"{self._capabilities.provider_schema_version}:order-book-l1-v1",
            bids=bids,
            asks=asks,
            fetched_at=now,
            observed_at=now,
            provider_latency_ms=round((time.perf_counter() - started) * 1000),
            raw_response=body,
            last_price=last_price,
        )

    def _fetch_watchlist_quotes_sync(
        self, provider_symbols: tuple[str, ...]
    ) -> tuple[WatchlistQuote, ...]:
        request_symbols = {
            self._quote_symbol(provider_symbol): provider_symbol
            for provider_symbol in provider_symbols
        }
        request = Request(
            f"{self._quote_endpoint}{','.join(request_symbols)}",
            headers={
                "Accept": "text/javascript, */*; q=0.01",
                "Accept-Language": "zh-CN,zh;q=0.9",
                "Referer": "https://finance.sina.com.cn/",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
            },
        )
        try:
            with urlopen(request, timeout=6) as response:  # noqa: S310 - fixed endpoint
                raw = response.read(500_001)
        except OSError as exc:
            raise ProviderUnavailableError("Sina public quote request failed") from exc
        if len(raw) > 500_000:
            raise UpstreamSchemaInvalidError("Sina public quote response exceeds the configured size limit")
        try:
            body = raw.decode("gbk")
        except UnicodeDecodeError as exc:
            raise UpstreamSchemaInvalidError("Sina public quote response is not GBK text") from exc
        observed_at = datetime.now(timezone.utc)
        payloads = {
            key: value
            for key, value in re.findall(r'var hq_str_([^=]+)="([^"]*)";', body)
            if value
        }
        quotes: dict[str, WatchlistQuote] = {}
        for request_symbol, provider_symbol in request_symbols.items():
            quote = self._watchlist_quote_from_payload(
                provider_symbol,
                request_symbol,
                payloads.get(request_symbol, ""),
                observed_at,
            )
            if quote is not None:
                quotes[provider_symbol] = quote
        return tuple(
            quote for provider_symbol in provider_symbols
            if (quote := quotes.get(provider_symbol)) is not None
        )

    @staticmethod
    def _quote_symbol(provider_symbol: str) -> str:
        normalized = provider_symbol.strip()
        if normalized.startswith("fx_s"):
            return normalized
        return f"nf_{normalized.upper()}"

    @staticmethod
    def _top_level(
        fields: list[str], *, price_index: int, quantity_index: int | None
    ) -> tuple[ProviderOrderBookLevel, ...]:
        price = _decimal_at(fields, price_index)
        if price is None or price <= 0:
            return ()
        quantity = _decimal_at(fields, quantity_index) if quantity_index is not None else None
        return (
            ProviderOrderBookLevel(
                level=1,
                price=price,
                quantity=quantity if quantity is not None and quantity >= 0 else None,
            ),
        )

    @classmethod
    def _watchlist_quote_from_payload(
        cls,
        provider_symbol: str,
        request_symbol: str,
        payload: str,
        observed_at: datetime,
    ) -> WatchlistQuote | None:
        fields = [field.strip() for field in payload.split(",")]
        if not payload or not fields:
            return None
        if provider_symbol.startswith("fx_s"):
            return cls._fx_watchlist_quote(provider_symbol, fields, observed_at)
        return cls._future_watchlist_quote(provider_symbol, request_symbol, fields, observed_at)

    @staticmethod
    def _fx_watchlist_quote(
        provider_symbol: str, fields: list[str], observed_at: datetime
    ) -> WatchlistQuote | None:
        # Sina FX compact quote order contains intraday open at 5, latest at 8
        # and absolute change at 11.  Derive the percentage from those values
        # rather than assuming an A-share percentage field.
        if len(fields) <= 11:
            return None
        symbol = provider_symbol.removeprefix("fx_s").upper()
        last = decimal_or_none(fields[8]) or decimal_or_none(fields[1])
        previous_close = decimal_or_none(fields[5])
        change = decimal_or_none(fields[11])
        if change is None and last is not None and previous_close is not None:
            change = last - previous_close
        return WatchlistQuote(
            instrument_id=f"FX_SPOT:OTC.FX:{symbol}",
            provider_id=SinaPublicProvider.provider_id,
            provider_symbol=provider_symbol,
            venue_id="OTC.FX",
            symbol=symbol,
            display_name=fields[9] if len(fields) > 9 and fields[9] else symbol,
            last=last,
            change=change,
            change_percent=percent_change(change, previous_close),
            volume=decimal_or_none(fields[4]) if len(fields) > 4 else None,
            turnover=None,
            turnover_rate=None,
            previous_close=previous_close,
            observed_at=observed_at,
        )

    @classmethod
    def _future_watchlist_quote(
        cls,
        provider_symbol: str,
        request_symbol: str,
        fields: list[str],
        observed_at: datetime,
    ) -> WatchlistQuote | None:
        symbol = provider_symbol.upper()
        if symbol in cls._cffex_symbols:
            if len(fields) <= 13:
                return None
            last = decimal_or_none(fields[3])
            previous_close = decimal_or_none(fields[13])
            volume = decimal_or_none(fields[4])
            turnover = decimal_or_none(fields[5])
            display_name = fields[-1] if fields and fields[-1] else symbol
            venue_id = "CN.CFFEX"
        else:
            if len(fields) <= 12:
                return None
            last = decimal_or_none(fields[5])
            previous_close = decimal_or_none(fields[9])
            volume = decimal_or_none(fields[12])
            turnover = None
            display_name = fields[0] or symbol
            venue_id = "CN.FUTURES"
        if last is None:
            return None
        change = last - previous_close if previous_close is not None else None
        return WatchlistQuote(
            instrument_id=f"FUTURE:{venue_id}:{symbol}",
            provider_id=SinaPublicProvider.provider_id,
            provider_symbol=provider_symbol,
            venue_id=venue_id,
            symbol=symbol,
            display_name=display_name,
            last=last,
            change=change,
            change_percent=percent_change(change, previous_close),
            volume=volume,
            turnover=turnover,
            turnover_rate=None,
            previous_close=previous_close,
            observed_at=observed_at,
        )

    def _fetch_fx(self, symbol: str, timeframe: CanonicalTimeframe, limit: int) -> ProviderBarPage:
        # Sina's public FX endpoint is itself a bounded recent-history feed.
        # Request the full canonical window so that any source-side ceiling is
        # returned intact rather than applying the old local 500-row cut.
        requested_length = min(50_000, max(5, limit))
        if timeframe is CanonicalTimeframe.D1:
            raw, raw_response, latency_ms = self._get_json("https://vip.stock.finance.sina.com.cn/forex/api/json.php/NewForexService.getDayKLine", {"symbol": symbol, "datalen": str(requested_length)})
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
            raw, raw_response, latency_ms = self._get_json("https://vip.stock.finance.sina.com.cn/forex/api/json.php/NewForexService.getMinKline", {"symbol": symbol, "scale": self._minute_scales[timeframe], "datalen": str(requested_length)})
            rows = [self._row_from_mapping(item, fx=True) for item in raw if isinstance(raw, list) and isinstance(item, dict)]
        return self._page(timeframe, rows, raw_response, latency_ms, history_complete=limit >= 50_000)

    def _fetch_future(self, symbol: str, timeframe: CanonicalTimeframe, limit: int) -> ProviderBarPage:
        service = "InnerFuturesNewService.getDailyKLine" if timeframe is CanonicalTimeframe.D1 else "InnerFuturesNewService.getFewMinLine"
        params = {"symbol": symbol}
        if timeframe is not CanonicalTimeframe.D1:
            params["type"] = self._minute_scales[timeframe]
        raw, raw_response, latency_ms = self._get_json(f"https://stock2.finance.sina.com.cn/futures/api/json.php/{service}", params)
        rows = [self._row_from_mapping(item, fx=False) for item in raw if isinstance(raw, list) and isinstance(item, dict)]
        return self._page(
            timeframe,
            rows[-limit:],
            raw_response,
            latency_ms,
            history_complete=len(rows) <= limit,
        )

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

    def _page(
        self,
        timeframe: CanonicalTimeframe,
        rows: list[str],
        raw_response: str,
        latency_ms: int,
        *,
        history_complete: bool = False,
    ) -> ProviderBarPage:
        if not rows:
            raise UpstreamSchemaInvalidError("Sina public response has no usable K-line rows")
        now = datetime.now(timezone.utc)
        return ProviderBarPage(
            self.provider_id,
            self._capabilities.provider_schema_version,
            timeframe,
            tuple(rows),
            now,
            now,
            latency_ms,
            raw_response,
            history_complete=history_complete,
        )


def _decimal_at(fields: list[str], index: int) -> Decimal | None:
    if index >= len(fields):
        return None
    try:
        value = fields[index].strip()
        return Decimal(value) if value else None
    except (InvalidOperation, ValueError):
        return None
