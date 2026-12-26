"""Public A-share quote pages. Trade pages are bounded prints, never exchange fills."""
from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import re
import time
from urllib.request import Request, urlopen

from platforms.data_hub.adapters.providers.tencent_public.provider import TencentUsPublicProvider
from platforms.data_hub.domain.canonical_trade_tape import TradeSide
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.market_query import Adjustment
from platforms.data_hub.domain.timeframe import CanonicalTimeframe as TF
from platforms.data_hub.ports.market_data_provider import (
    ProviderBarPage, ProviderBarRequest, ProviderTradePrint, ProviderTradeTapePage, ProviderTradeTapeRequest,
)
from platforms.shared.kernel.errors import ProviderUnavailableError, UpstreamSchemaInvalidError

_CST = timezone(timedelta(hours=8))
_VENUES = {'sh': 'CN.SSE', 'sz': 'CN.SZSE', 'bj': 'CN.BSE'}


def _read(url: str) -> str:
    request = Request(url, headers={'Referer': 'https://gu.qq.com/', 'User-Agent': 'Mozilla/5.0'})
    try:
        with urlopen(request, timeout=5) as response:
            raw = response.read(2_500_001)
    except OSError as exc:
        raise ProviderUnavailableError('Tencent CN public request failed') from exc
    if len(raw) > 2_500_000:
        raise UpstreamSchemaInvalidError('Oversized public response')
    return raw.decode('utf-8')


def _detail(symbol: str, action: str, page: int = 0) -> tuple[int, str]:
    raw = _read(f'https://stock.gtimg.cn/data/index.php?appn=detail&action={action}&c={symbol}&p={page}')
    if not raw.strip():
        return 0, ''
    prefix = 'time' if action == 'state' else 'data'
    match = re.fullmatch(rf'v_detail_{prefix}_{re.escape(symbol)}=(\[.*\]);?', raw.strip())
    if match:
        try:
            number, body = json.loads(match[1])
            if isinstance(number, int) and isinstance(body, str):
                return number, body
        except (ValueError, TypeError):
            pass
    raise UpstreamSchemaInvalidError('Unrecognized Tencent detail envelope')


def _print(raw: str, date: str) -> ProviderTradePrint:
    try:
        seq, clock, price, change, lots, turnover, side = raw.split('/')
        event_time = datetime.strptime(f'{date} {clock}', '%Y%m%d %H:%M:%S').replace(tzinfo=_CST)
        px, quantity = Decimal(price), Decimal(lots)
        if not (seq.isdigit() and px.is_finite() and px > 0 and quantity.is_finite()):
            raise ValueError
        if quantity > 0:
            shares = quantity * 100
        elif (lots == '0' and side in ('B', 'S') and re.fullmatch(r'[0-9]+\.[0-9]{2}', price)
              and re.fullmatch(r'-?[0-9]+\.[0-9]{2}', change) and re.fullmatch(r'[1-9][0-9]*', turnover)
              and Decimal(turnover) < px * 100):
            # Tencent can report zero whole lots with a positive amount below
            # one lot. The amount cannot establish an exact share count.
            shares = None
        else:
            raise ValueError
        return ProviderTradePrint(int(seq) + 1, event_time.astimezone(timezone.utc), px, shares,
                                  {'B': TradeSide.BUY, 'S': TradeSide.SELL, 'M': TradeSide.NEUTRAL}.get(side, TradeSide.UNKNOWN))
    except (ValueError, InvalidOperation) as exc:
        raise UpstreamSchemaInvalidError('Invalid Tencent trade print') from exc


class TencentChinaProvider(TencentUsPublicProvider):
    """Use the same compact quote wire format as Tencent US but a distinct catalog and units."""
    provider_id = 'tencent_cn_public'
    _periods = {TF.D1: 'day', TF.MONTH1: 'month', TF.M1: 'm1', TF.M5: 'm5',
                TF.M15: 'm15', TF.M30: 'm30', TF.H1: 'm60'}

    def __init__(self) -> None:
        super().__init__()
        self._capabilities = replace(self._capabilities, provider_schema_version='tencent-cn-kline-v1',
                                     supported_data_kinds=self._capabilities.supported_data_kinds | {MarketDataKind.TICK})

    @staticmethod
    def _watchlist_quote_from_payload(provider_symbol, quote_symbol, payload, observed_at):
        parsed = TencentUsPublicProvider._watchlist_quote_from_payload(provider_symbol, quote_symbol, payload, observed_at)
        if parsed is None or parsed.symbol != provider_symbol[2:]:
            return None
        venue = _VENUES[provider_symbol[:2]]
        return replace(parsed, provider_id=TencentChinaProvider.provider_id,
                       instrument_id=f'EQUITY:{venue}:{parsed.symbol}', venue_id=venue,
                       volume=parsed.volume * 100 if parsed.volume is not None else None,
                       turnover=parsed.turnover * 10000 if parsed.turnover is not None else None)

    async def fetch_order_book(self, request):
        book = await super().fetch_order_book(request)
        def shares(levels):
            return tuple(replace(level, quantity=level.quantity * 100 if level.quantity is not None else None)
                         for level in levels)
        return replace(book, bids=shares(book.bids), asks=shares(book.asks))

    async def fetch_bars(self, request: ProviderBarRequest) -> ProviderBarPage:
        if request.adjustment != Adjustment.NONE or request.timeframe not in self._periods:
            raise UpstreamSchemaInvalidError('Tencent CN only supports declared unadjusted periods')
        return await asyncio.to_thread(self._bars, request)

    def _bars(self, request: ProviderBarRequest) -> ProviderBarPage:
        symbol = request.provider_symbol
        if not re.fullmatch(r'(sh|sz|bj)\d{6}', symbol):
            raise UpstreamSchemaInvalidError('Invalid CN symbol')
        start = time.monotonic()
        period = self._periods[request.timeframe]
        intraday = period.startswith('m') and period != 'month'
        limit = min(640, max(2, request.limit))
        url = (f'https://ifzq.gtimg.cn/appstock/app/kline/mkline?param={symbol},{period},,{limit}'
               if intraday else f'{self._endpoint}?param={symbol},{period},,,{limit},')
        raw = _read(url)
        rows = []
        try:
            for row in json.loads(raw)['data'][symbol][period]:
                label = datetime.strptime(row[0], '%Y%m%d%H%M').strftime('%Y-%m-%d %H:%M') if intraday else row[0]
                shares = Decimal(row[5]) * 100
                rows.append(','.join((label, *map(str, row[1:5]), str(shares), '')))
        except (KeyError, IndexError, TypeError, ValueError, InvalidOperation) as exc:
            raise UpstreamSchemaInvalidError('Invalid Tencent CN bars') from exc
        if not rows:
            raise ProviderUnavailableError('Tencent CN has no bars for this instrument and period')
        now = datetime.now(timezone.utc)
        return ProviderBarPage(self.provider_id, self._capabilities.provider_schema_version, request.timeframe,
                               tuple(rows[-limit:]), now, now, round((time.monotonic()-start)*1000), raw,
                               history_complete=False)

    async def fetch_trade_tape(self, request: ProviderTradeTapeRequest) -> ProviderTradeTapePage:
        return await asyncio.to_thread(self._tape, request)

    def _tape(self, request: ProviderTradeTapeRequest) -> ProviderTradeTapePage:
        symbol = request.provider_symbol
        if not re.fullmatch(r'(sh|sz|bj)\d{6}', symbol):
            raise UpstreamSchemaInvalidError('Invalid CN symbol')
        start = time.monotonic()
        day, ranges = _detail(symbol, 'state')
        pages = ranges.strip('|').split('|') if ranges else []
        if pages and len(str(day)) != 8:
            raise UpstreamSchemaInvalidError('Missing Tencent session date')
        prints, raw = {}, []
        # Only the newest two pages per refresh. Stable page sequence keeps
        # the overlap safe across polls, even when prints share a timestamp.
        for index in range(max(0, len(pages)-2), len(pages)):
            number, body = _detail(symbol, 'data', index)
            if number != index or not body:
                raise ProviderUnavailableError('Tencent detail page is not yet available')
            raw.append(body)
            for cell in body.strip('|').split('|'):
                item = _print(cell, str(day))
                prints[item.sequence] = item
        now = datetime.now(timezone.utc)
        trades = tuple(prints[i] for i in sorted(prints)[-request.limit:])
        return ProviderTradeTapePage(self.provider_id, 'tencent-cn-detail-v1', trades, now, now,
                                     round((time.monotonic()-start)*1000), json.dumps([day, raw]))
