"""Read the current A-share listing snapshot from EastMoney's public list endpoint."""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamSchemaInvalidError


@dataclass(frozen=True, slots=True)
class ListedEquity:
    """A current listed equity suitable for the canonical A-share instrument catalog."""

    venue_id: str
    symbol: str
    display_name: str

    @property
    def instrument_id(self) -> str:
        return f"EQUITY:{self.venue_id}:{self.symbol}"

    @property
    def provider_symbol(self) -> str:
        return f"{1 if self.venue_id == 'CN.SSE' else 0}.{self.symbol}"


@dataclass(frozen=True, slots=True)
class _MarketList:
    venue_id: str
    filter_expression: str
    allowed_prefixes: tuple[str, ...]


class EastMoneyListedEquitiesClient:
    """Small bounded client for the public A-share listing endpoint.

    The market filters intentionally include Shanghai (including STAR), Shenzhen
    (including ChiNext), and Beijing-listed equities only. Prefix validation is
    applied after every response to avoid importing indices, funds, or B shares.
    """

    endpoint = "https://push2.eastmoney.com/api/qt/clist/get"
    _max_response_bytes = 1_000_000
    _page_size = 500
    _markets = (
        _MarketList("CN.SSE", "m:1+t:2,m:1+t:23", ("6",)),
        _MarketList("CN.SZSE", "m:0+t:6,m:0+t:80", ("0", "3")),
        _MarketList("CN.BSE", "m:0+t:81,m:0+t:82", ("4", "8")),
    )

    async def fetch_all(self) -> list[ListedEquity]:
        results: dict[str, ListedEquity] = {}
        for market in self._markets:
            for equity in await self._fetch_market(market):
                existing = results.get(equity.instrument_id)
                if existing is not None and existing != equity:
                    raise UpstreamSchemaInvalidError(
                        f"EastMoney returned conflicting data for '{equity.instrument_id}'"
                    )
                results[equity.instrument_id] = equity
        return sorted(results.values(), key=lambda value: value.instrument_id)

    async def _fetch_market(self, market: _MarketList) -> list[ListedEquity]:
        page = 1
        expected_total: int | None = None
        results: list[ListedEquity] = []
        while True:
            payload = await self._fetch_page(market.filter_expression, page)
            rows, total = self._parse_page(payload)
            if expected_total is None:
                expected_total = total
            elif total != expected_total:
                raise UpstreamSchemaInvalidError(
                    "EastMoney listing total changed during pagination"
                )
            results.extend(self._to_listed_equities(rows, market))
            if not rows or page * self._page_size >= total:
                break
            page += 1
            if page > 30:
                raise UpstreamSchemaInvalidError(
                    "EastMoney listing pagination exceeded the safety limit"
                )
        if not results:
            raise UpstreamSchemaInvalidError(
                f"EastMoney returned no {market.venue_id} A-share listings"
            )
        return results

    async def _fetch_page(self, filter_expression: str, page: int) -> dict[str, Any]:
        try:
            return await asyncio.to_thread(self._fetch_page_sync, filter_expression, page)
        except ProviderUnavailableError:
            await asyncio.sleep(0.5)
            return await asyncio.to_thread(self._fetch_page_sync, filter_expression, page)

    def _fetch_page_sync(self, filter_expression: str, page: int) -> dict[str, Any]:
        params = {
            "pn": str(page),
            "pz": str(self._page_size),
            "po": "1",
            "np": "1",
            "fltt": "2",
            "invt": "2",
            "fid": "f3",
            "fs": filter_expression,
            "fields": "f12,f13,f14",
        }
        request = Request(
            f"{self.endpoint}?{urlencode(params)}",
            headers={
                "Accept": "application/json, text/plain, */*",
                "Referer": "https://quote.eastmoney.com/",
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
                ),
            },
            method="GET",
        )
        started = time.perf_counter()
        try:
            with urlopen(request, timeout=10) as response:  # noqa: S310 - endpoint is fixed above
                body = response.read(self._max_response_bytes + 1)
        except HTTPError as exc:
            raise ProviderUnavailableError(
                f"EastMoney listing endpoint returned HTTP {exc.code}"
            ) from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise ProviderUnavailableError("EastMoney listing network request failed") from exc
        if len(body) > self._max_response_bytes:
            raise UpstreamSchemaInvalidError(
                "EastMoney listing response exceeds the configured size limit"
            )
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise UpstreamSchemaInvalidError(
                "EastMoney listing response is not UTF-8 JSON"
            ) from exc
        if not isinstance(payload, dict):
            raise UpstreamSchemaInvalidError("EastMoney listing response root is not an object")
        if round((time.perf_counter() - started) * 1000) > 30_000:
            raise ProviderUnavailableError("EastMoney listing request exceeded the latency limit")
        return payload

    @staticmethod
    def _parse_page(payload: dict[str, Any]) -> tuple[list[dict[str, Any]], int]:
        data = payload.get("data")
        if not isinstance(data, dict):
            raise UpstreamSchemaInvalidError("EastMoney listing response has no data object")
        total = data.get("total")
        raw_rows = data.get("diff")
        if not isinstance(total, int) or total < 0:
            raise UpstreamSchemaInvalidError("EastMoney listing response has an invalid total")
        if isinstance(raw_rows, dict):
            raw_rows = list(raw_rows.values())
        if not isinstance(raw_rows, list) or not all(
            isinstance(row, dict) for row in raw_rows
        ):
            raise UpstreamSchemaInvalidError(
                "EastMoney listing response has an invalid diff collection"
            )
        return raw_rows, total

    @staticmethod
    def _to_listed_equities(
        rows: list[dict[str, Any]], market: _MarketList
    ) -> list[ListedEquity]:
        results: list[ListedEquity] = []
        for row in rows:
            symbol = str(row.get("f12") or "").strip()
            display_name = str(row.get("f14") or "").strip()
            if (
                len(symbol) != 6
                or not symbol.isascii()
                or not symbol.isdigit()
                or not symbol.startswith(market.allowed_prefixes)
                or (market.venue_id == "CN.BSE" and symbol.startswith("899"))
                or not display_name
                or display_name == "-"
            ):
                continue
            results.append(ListedEquity(market.venue_id, symbol, display_name))
        return results
