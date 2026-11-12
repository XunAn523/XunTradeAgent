"""A bounded adapter for EastMoney's public A-share suggestion endpoint."""

from __future__ import annotations

import asyncio
import json
import re
import time
import os
from dataclasses import asdict
from platforms.shared.adapters.cache import RedisJsonCache
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from platforms.data_hub.adapters.providers.eastmoney_public.endpoints import eastmoney_headers
from platforms.data_hub.domain.instrument import AssetClass, Instrument
from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamSchemaInvalidError


_CODE_WITH_VENUE = re.compile(
    r"^(?:(?:SH|SZ|BJ))?(\d{1,6})(?:\.(?:SH|SZ|BJ))?$", re.IGNORECASE
)


class EastMoneyInstrumentSearchClient:
    """Look up A-share instruments using the public quote-page suggestion API.

    Results are intentionally volatile: callers use them to resolve a symbol
    for the current process, while the PostgreSQL catalog remains the durable
    authority after the scheduled catalog sync has run.
    """

    endpoint = "https://searchapi.eastmoney.com/api/suggest/get"
    _max_response_bytes = 500_000
    _result_limit = 50
    _cache_ttl_seconds = 30.0
    _minimum_request_interval_seconds = 0.35

    def __init__(self) -> None:
        self._cache: dict[str, tuple[float, tuple[Instrument, ...]]] = {}
        self._request_lock = asyncio.Lock()
        self._last_request_at = 0.0
        self._redis_cache=RedisJsonCache.configured('eastmoney-search')
        self._redis_coordination=None
        if self._redis_cache is not None:
            from redis.asyncio import Redis
            self._redis_coordination=Redis.from_url(os.environ['REDIS_COORDINATION_URL'],socket_connect_timeout=2,socket_timeout=2,max_connections=8)

    async def search(self, query: str) -> list[Instrument]:
        normalized = self.normalize_query(query)
        if not normalized:
            return []
        if self._redis_cache is not None:
            identity={'query':normalized.casefold(),'source':'eastmoney_public','schema':'suggest-v1'}
            cached=await self._redis_cache.get(identity)
            if cached is not None:return [Instrument(**{**item,'asset_class':AssetClass(item['asset_class'])}) for item in cached]
            from platforms.data_hub.adapters.cache.redis_singleflight_coordinator import RedisSingleFlightCoordinator
            async with RedisSingleFlightCoordinator(self._redis_coordination).lock('search:'+self._redis_cache.key(identity)):
                cached=await self._redis_cache.get(identity)
                if cached is not None:return [Instrument(**{**item,'asset_class':AssetClass(item['asset_class'])}) for item in cached]
                from platforms.data_hub.adapters.rate_limit.redis_provider_limiter import RedisProviderLimiter
                limiter=RedisProviderLimiter(self._redis_coordination,rate_per_second=2,burst=4)
                await limiter.acquire('eastmoney_public')
                try:
                    instruments=await asyncio.to_thread(self._fetch_sync,normalized)
                    await limiter.record_success('eastmoney_public')
                except BaseException:
                    await limiter.record_failure('eastmoney_public')
                    raise
                await self._redis_cache.set(identity,[asdict(item) for item in instruments],30)
                return instruments
        cached = self._cache.get(normalized.casefold())
        if cached is not None and time.monotonic() - cached[0] < self._cache_ttl_seconds:
            return list(cached[1])
        async with self._request_lock:
            cached = self._cache.get(normalized.casefold())
            if cached is not None and time.monotonic() - cached[0] < self._cache_ttl_seconds:
                return list(cached[1])
            wait_seconds = self._minimum_request_interval_seconds - (
                time.monotonic() - self._last_request_at
            )
            if wait_seconds > 0:
                await asyncio.sleep(wait_seconds)
            try:
                instruments = await asyncio.to_thread(self._fetch_sync, normalized)
            finally:
                self._last_request_at = time.monotonic()
            result = tuple(instruments)
            self._cache[normalized.casefold()] = (time.monotonic(), result)
            return list(result)

    async def close(self):
        if self._redis_cache is not None:await self._redis_cache.close()
        if self._redis_coordination is not None:await self._redis_coordination.aclose()

    @staticmethod
    def normalize_query(query: str) -> str:
        """Accept common A-share symbol forms such as ``688449.SH``."""

        value = query.strip()
        if not value:
            return ""
        matched = _CODE_WITH_VENUE.fullmatch(value)
        if matched:
            return matched.group(1)
        return " ".join(value.split())

    def _fetch_sync(self, query: str) -> list[Instrument]:
        request = Request(
            f"{self.endpoint}?{urlencode({'input': query, 'type': '14', 'count': self._result_limit})}",
            headers=eastmoney_headers(referer="https://quote.eastmoney.com/"),
            method="GET",
        )
        try:
            with urlopen(request, timeout=6) as response:  # noqa: S310 - endpoint is fixed above
                body = response.read(self._max_response_bytes + 1)
        except HTTPError as exc:
            raise ProviderUnavailableError(
                f"EastMoney instrument search returned HTTP {exc.code}"
            ) from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise ProviderUnavailableError("EastMoney instrument search network request failed") from exc
        if len(body) > self._max_response_bytes:
            raise UpstreamSchemaInvalidError(
                "EastMoney instrument search response exceeds the configured size limit"
            )
        if not body:
            raise ProviderUnavailableError("EastMoney instrument search returned an empty response")
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise UpstreamSchemaInvalidError(
                "EastMoney instrument search response is not UTF-8 JSON"
            ) from exc
        return self._parse_payload(payload, query)

    @staticmethod
    def _parse_payload(payload: Any, query: str) -> list[Instrument]:
        table = payload.get("QuotationCodeTable") if isinstance(payload, dict) else None
        rows = table.get("Data") if isinstance(table, dict) else None
        if not isinstance(rows, list):
            raise UpstreamSchemaInvalidError(
                "EastMoney instrument search response has no quotation result collection"
            )
        results: dict[str, Instrument] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            instrument = EastMoneyInstrumentSearchClient._instrument_from_row(row)
            if instrument is not None:
                results[instrument.instrument_id] = instrument
        ordered = sorted(
            results.values(),
            key=lambda item: (
                not item.symbol.startswith(query) if query.isdigit() else False,
                item.symbol,
            ),
        )
        return ordered[: EastMoneyInstrumentSearchClient._result_limit]

    @staticmethod
    def _instrument_from_row(row: dict[str, Any]) -> Instrument | None:
        symbol = str(row.get("Code") or "").strip()
        display_name = str(row.get("Name") or "").strip()
        quote_id = str(row.get("QuoteID") or "").strip()
        venue_id = EastMoneyInstrumentSearchClient._venue_from_quote(symbol, quote_id)
        if venue_id is None or not display_name:
            return None
        return Instrument(
            instrument_id=Instrument.build_id(AssetClass.EQUITY, venue_id, symbol),
            asset_class=AssetClass.EQUITY,
            venue_id=venue_id,
            symbol=symbol,
            display_name=display_name,
            quote_currency="CNY",
            volume_unit="SHARE",
        )

    @staticmethod
    def _venue_from_quote(symbol: str, quote_id: str) -> str | None:
        if len(symbol) != 6 or not symbol.isascii() or not symbol.isdigit():
            return None
        if quote_id == f"1.{symbol}" and symbol.startswith("6"):
            return "CN.SSE"
        if quote_id == f"0.{symbol}" and symbol.startswith(("0", "3")):
            return "CN.SZSE"
        if (
            quote_id == f"0.{symbol}"
            and symbol.startswith(("4", "8", "9"))
            and not symbol.startswith("899")
        ):
            return "CN.BSE"
        return None
