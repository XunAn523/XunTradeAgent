"""Real-time A-share watchlist quotes from EastMoney's public quote endpoint."""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from platforms.data_hub.adapters.providers.eastmoney_public.endpoints import (
    EASTMONEY_WEB_TOKEN,
    WATCHLIST_QUOTE_ENDPOINTS,
    EastMoneyEndpoint,
    eastmoney_headers,
)
from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamSchemaInvalidError


@dataclass(frozen=True, slots=True)
class AshareWatchlistQuote:
    """Provider-normalized, display-only quote fields for a selectable A-share."""

    instrument_id: str
    provider_symbol: str
    venue_id: str
    symbol: str
    display_name: str
    last: Decimal | None
    change: Decimal | None
    change_percent: Decimal | None
    volume: Decimal | None
    turnover: Decimal | None
    turnover_rate: Decimal | None
    previous_close: Decimal | None
    observed_at: datetime

    def to_dict(self) -> dict[str, str | None]:
        return {
            "instrument_id": self.instrument_id,
            "provider_id": "eastmoney_public",
            "provider_symbol": self.provider_symbol,
            "venue_id": self.venue_id,
            "symbol": self.symbol,
            "display_name": self.display_name,
            "last": _decimal_text(self.last),
            "change": _decimal_text(self.change),
            "change_percent": _decimal_text(self.change_percent),
            "volume": _decimal_text(self.volume),
            "turnover": _decimal_text(self.turnover),
            "turnover_rate": _decimal_text(self.turnover_rate),
            "previous_close": _decimal_text(self.previous_close),
            "observed_at": self.observed_at.isoformat(),
        }


class EastMoneyWatchlistClient:
    """Fetch a small bounded list of public A-share quotes in one request."""

    _max_response_bytes = 500_000
    _max_symbols = 12

    async def fetch(self, provider_symbols: tuple[str, ...]) -> tuple[AshareWatchlistQuote, ...]:
        if not provider_symbols or len(provider_symbols) > self._max_symbols:
            raise ValueError(f"EastMoney watchlist requires 1-{self._max_symbols} symbols")
        try:
            return await asyncio.to_thread(self._fetch_sync, provider_symbols)
        except ProviderUnavailableError:
            await asyncio.sleep(0.35)
            return await asyncio.to_thread(self._fetch_sync, provider_symbols)

    def _fetch_sync(self, provider_symbols: tuple[str, ...]) -> tuple[AshareWatchlistQuote, ...]:
        last_error: ProviderUnavailableError | None = None
        for endpoint in WATCHLIST_QUOTE_ENDPOINTS:
            try:
                return self._fetch_from_endpoint(endpoint, provider_symbols)
            except ProviderUnavailableError as exc:
                last_error = exc
        raise ProviderUnavailableError("EastMoney watchlist quote endpoint pool is unavailable") from last_error

    def _fetch_from_endpoint(
        self, endpoint: EastMoneyEndpoint, provider_symbols: tuple[str, ...]
    ) -> tuple[AshareWatchlistQuote, ...]:
        params = {
            "secids": ",".join(provider_symbols),
            "fields": "f2,f3,f4,f5,f6,f8,f12,f13,f14,f18,f124",
            "fltt": "2",
            "invt": "2",
            "ut": EASTMONEY_WEB_TOKEN,
        }
        request = Request(
            f"{endpoint.url}?{urlencode(params)}",
            headers=eastmoney_headers(
                referer="https://quote.eastmoney.com/",
                logical_host=endpoint.logical_host,
            ),
            method="GET",
        )
        started = time.perf_counter()
        try:
            with urlopen(request, timeout=6) as response:  # noqa: S310 - endpoint is fixed above
                body = response.read(self._max_response_bytes + 1)
        except HTTPError as exc:
            raise ProviderUnavailableError(
                f"EastMoney watchlist quote endpoint returned HTTP {exc.code}"
            ) from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise ProviderUnavailableError("EastMoney watchlist quote network request failed") from exc
        if len(body) > self._max_response_bytes:
            raise UpstreamSchemaInvalidError(
                "EastMoney watchlist quote response exceeds the configured size limit"
            )
        if not body:
            raise ProviderUnavailableError("EastMoney watchlist quote endpoint returned an empty response")
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise UpstreamSchemaInvalidError(
                "EastMoney watchlist quote response is not UTF-8 JSON"
            ) from exc
        if (time.perf_counter() - started) > 15:
            raise ProviderUnavailableError("EastMoney watchlist quote request exceeded the latency limit")
        return self._parse_payload(payload, provider_symbols)

    @staticmethod
    def _parse_payload(
        payload: Any, provider_symbols: tuple[str, ...]
    ) -> tuple[AshareWatchlistQuote, ...]:
        data = payload.get("data") if isinstance(payload, dict) else None
        rows = data.get("diff") if isinstance(data, dict) else None
        if not isinstance(rows, list):
            raise UpstreamSchemaInvalidError(
                "EastMoney watchlist quote response has no data.diff collection"
            )
        observed_at = datetime.now(timezone.utc)
        quotes: dict[str, AshareWatchlistQuote] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            quote = EastMoneyWatchlistClient._quote_from_row(row, observed_at)
            if quote is not None:
                quotes[quote.provider_symbol] = quote
        return tuple(quote for symbol in provider_symbols if (quote := quotes.get(symbol)) is not None)

    @staticmethod
    def _quote_from_row(row: dict[str, Any], observed_at: datetime) -> AshareWatchlistQuote | None:
        symbol = str(row.get("f12") or "").strip()
        display_name = str(row.get("f14") or "").strip()
        market_value = row.get("f13")
        market = str(market_value).strip() if market_value is not None else ""
        venue_id = _venue_id(symbol, market)
        if venue_id is None or not display_name:
            return None
        provider_symbol = f"{market}.{symbol}"
        return AshareWatchlistQuote(
            instrument_id=f"EQUITY:{venue_id}:{symbol}",
            provider_symbol=provider_symbol,
            venue_id=venue_id,
            symbol=symbol,
            display_name=display_name,
            last=_as_decimal(row.get("f2")),
            change=_as_decimal(row.get("f4")),
            change_percent=_as_decimal(row.get("f3")),
            volume=_as_decimal(row.get("f5")),
            turnover=_as_decimal(row.get("f6")),
            turnover_rate=_as_decimal(row.get("f8")),
            previous_close=_as_decimal(row.get("f18")),
            observed_at=observed_at,
        )


def _venue_id(symbol: str, market: str) -> str | None:
    if len(symbol) != 6 or not symbol.isascii() or not symbol.isdigit():
        return None
    if market == "1" and symbol.startswith("6"):
        return "CN.SSE"
    if market == "0" and symbol.startswith(("0", "3")):
        return "CN.SZSE"
    if market == "0" and symbol.startswith(("4", "8", "9")) and not symbol.startswith("899"):
        return "CN.BSE"
    return None


def _as_decimal(value: Any) -> Decimal | None:
    if value is None or value == "-":
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _decimal_text(value: Decimal | None) -> str | None:
    return format(value, "f") if value is not None else None
