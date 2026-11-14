from __future__ import annotations

import json
import asyncio
import random
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from platforms.data_hub.adapters.providers.eastmoney_public.endpoints import (
    EASTMONEY_WEB_TOKEN,
    KLINE_ENDPOINTS,
    EastMoneyEndpoint,
    eastmoney_headers,
)
from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamRateLimitedError, UpstreamSchemaInvalidError
from platforms.shared.kernel.collection_failures import retry_after,network_reason


@dataclass(frozen=True, slots=True)
class EastMoneyHttpResponse:
    payload: dict[str, Any]
    raw_response: str
    latency_ms: int


class _TransientNetworkError(ProviderUnavailableError):
    """Internal retry marker; callers still receive PROVIDER_UNAVAILABLE."""


class EastMoneyHttpClient:
    """Small, non-browser client for the documented MVP public-web endpoint."""

    _max_response_bytes = 2_500_000

    def __init__(self, endpoints: tuple[EastMoneyEndpoint, ...] = KLINE_ENDPOINTS) -> None:
        if not endpoints:
            raise ValueError("EastMoney K-line endpoint pool must not be empty")
        self._endpoints = endpoints

    async def fetch_kline(self, params: dict[str, str]) -> EastMoneyHttpResponse:
        try:
            return await asyncio.to_thread(self._fetch_sync, params)
        except _TransientNetworkError:
            await asyncio.sleep(random.uniform(0.25, 0.75))
            try:
                return await asyncio.to_thread(self._fetch_sync, params)
            except _TransientNetworkError as exc:
                raise ProviderUnavailableError("EastMoney network request failed after one retry",details=exc.details) from exc

    async def fetch_stock_detail(self, params: dict[str, str]) -> EastMoneyHttpResponse:
        """Fetch a bounded stock-detail payload, such as an A-share order book."""
        return await self.fetch_kline(params)

    def _fetch_sync(self, params: dict[str, str]) -> EastMoneyHttpResponse:
        last_error: _TransientNetworkError | None = None
        for endpoint in self._endpoints:
            try:
                return self._fetch_from_endpoint(endpoint, params)
            except _TransientNetworkError as exc:
                last_error = exc
        raise _TransientNetworkError("EastMoney K-line endpoint pool is unavailable",details=last_error.details if last_error else {}) from last_error

    def _fetch_from_endpoint(
        self, endpoint: EastMoneyEndpoint, params: dict[str, str]
    ) -> EastMoneyHttpResponse:
        request_params = {"ut": EASTMONEY_WEB_TOKEN, **params}
        url = f"{endpoint.url}?{urlencode(request_params)}"
        request = Request(
            url,
            headers=eastmoney_headers(
                referer="https://quote.eastmoney.com/",
                logical_host=endpoint.logical_host,
            ),
            method="GET",
        )
        started = time.perf_counter()
        try:
            with urlopen(request, timeout=5) as response:  # noqa: S310 - endpoint is fixed above
                body = response.read(self._max_response_bytes + 1)
                if len(body) > self._max_response_bytes:
                    raise UpstreamSchemaInvalidError("EastMoney response exceeds the configured size limit",details={'stage':'decode','reason':'RESPONSE_TOO_LARGE'})
                if not body:
                    raise _TransientNetworkError("EastMoney endpoint returned an empty response",details={'stage':'upstream_http','reason':'EMPTY_RESPONSE'})
                raw = body.decode("utf-8")
        except HTTPError as exc:
            detail={'stage':'upstream_http','reason':'HTTP_STATUS','http_status':exc.code}
            delay=retry_after(exc.headers.get('Retry-After') if exc.headers else None)
            if delay is not None:detail['retry_after_seconds']=delay
            if exc.code in {429, 503}:
                raise UpstreamRateLimitedError("EastMoney rejected the request",details=detail) from exc
            raise ProviderUnavailableError(f"EastMoney returned HTTP {exc.code}",details=detail) from exc
        except UnicodeDecodeError as exc:
            raise UpstreamSchemaInvalidError("EastMoney response is not UTF-8 JSON",details={'stage':'decode','reason':'INVALID_UTF8'}) from exc
        except (URLError, TimeoutError, OSError) as exc:
            reason=network_reason(exc)
            if reason=='TLS_CERTIFICATE':
                raise ProviderUnavailableError('EastMoney TLS certificate verification failed',details={'stage':'upstream_http','reason':reason}) from exc
            raise _TransientNetworkError("EastMoney network request failed",details={'stage':'upstream_http','reason':reason}) from exc
        latency_ms = round((time.perf_counter() - started) * 1000)
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise UpstreamSchemaInvalidError("EastMoney response is not JSON",details={'stage':'decode','reason':'INVALID_JSON'}) from exc
        return EastMoneyHttpResponse(payload=payload, raw_response=raw, latency_ms=latency_ms)
