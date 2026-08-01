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

from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamRateLimitedError, UpstreamSchemaInvalidError


@dataclass(frozen=True, slots=True)
class EastMoneyHttpResponse:
    payload: dict[str, Any]
    raw_response: str
    latency_ms: int


class _TransientNetworkError(ProviderUnavailableError):
    """Internal retry marker; callers still receive PROVIDER_UNAVAILABLE."""


class EastMoneyHttpClient:
    """Small, non-browser client for the documented MVP public-web endpoint."""

    endpoint = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
    _max_response_bytes = 2_500_000

    async def fetch_kline(self, params: dict[str, str]) -> EastMoneyHttpResponse:
        try:
            return await asyncio.to_thread(self._fetch_sync, params)
        except _TransientNetworkError:
            await asyncio.sleep(random.uniform(0.25, 0.75))
            try:
                return await asyncio.to_thread(self._fetch_sync, params)
            except _TransientNetworkError as exc:
                raise ProviderUnavailableError("EastMoney network request failed after one retry") from exc

    def _fetch_sync(self, params: dict[str, str]) -> EastMoneyHttpResponse:
        url = f"{self.endpoint}?{urlencode(params)}"
        request = Request(
            url,
            headers={"Accept": "application/json", "User-Agent": "XunTradeAgent/0.1"},
            method="GET",
        )
        started = time.perf_counter()
        try:
            with urlopen(request, timeout=5) as response:  # noqa: S310 - endpoint is fixed above
                body = response.read(self._max_response_bytes + 1)
                if len(body) > self._max_response_bytes:
                    raise UpstreamSchemaInvalidError("EastMoney response exceeds the configured size limit")
                raw = body.decode("utf-8")
        except HTTPError as exc:
            if exc.code in {429, 503}:
                raise UpstreamRateLimitedError("EastMoney rejected the request") from exc
            raise ProviderUnavailableError(f"EastMoney returned HTTP {exc.code}") from exc
        except UnicodeDecodeError as exc:
            raise UpstreamSchemaInvalidError("EastMoney response is not UTF-8 JSON") from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise _TransientNetworkError("EastMoney network request failed") from exc
        latency_ms = round((time.perf_counter() - started) * 1000)
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise UpstreamSchemaInvalidError("EastMoney response is not JSON") from exc
        return EastMoneyHttpResponse(payload=payload, raw_response=raw, latency_ms=latency_ms)
