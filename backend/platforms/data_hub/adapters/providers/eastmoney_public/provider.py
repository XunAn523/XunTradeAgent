from __future__ import annotations

from datetime import datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation

from platforms.data_hub.adapters.providers.eastmoney_public.capabilities import eastmoney_capabilities
from platforms.data_hub.adapters.providers.eastmoney_public.client import EastMoneyHttpClient
from platforms.data_hub.adapters.providers.eastmoney_public.endpoints import (
    ORDER_BOOK_ENDPOINTS,
    TRADE_TAPE_ENDPOINTS,
)
from platforms.data_hub.domain.canonical_trade_tape import TradeSide
from platforms.data_hub.adapters.providers.eastmoney_public.watchlist import (
    AshareWatchlistQuote,
    EastMoneyWatchlistClient,
)
from platforms.data_hub.domain.market_query import Adjustment
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.factories.timeframe_mapping_factory import TimeframeMappingFactory
from platforms.data_hub.ports.market_data_provider import (
    ProviderBarPage,
    ProviderBarRequest,
    ProviderHealth,
    ProviderOrderBookLevel,
    ProviderOrderBookPage,
    ProviderOrderBookRequest,
    ProviderTradePrint,
    ProviderTradeTapePage,
    ProviderTradeTapeRequest,
)
from platforms.shared.kernel.errors import HistoryRangeNotAvailableError, UpstreamSchemaInvalidError


_ORDER_BOOK_FIELDS = ",".join(
    (
        "f43",  # Last price: keeps the public stock-detail profile active.
        "f57",
        "f58",
        "f531",  # Detail-page profile sentinel required for the visible L1 ladder.
        *(f"f{field}" for field in range(11, 41)),
    )
)


class EastMoneyProvider:
    provider_id = "eastmoney_public"

    def __init__(
        self,
        client: EastMoneyHttpClient,
        timeframe_mapping: TimeframeMappingFactory,
        watchlist_client: EastMoneyWatchlistClient | None = None,
        order_book_client: EastMoneyHttpClient | None = None,
        trade_tape_client: EastMoneyHttpClient | None = None,
    ) -> None:
        self._client = client
        self._watchlist_client = watchlist_client or EastMoneyWatchlistClient()
        self._order_book_client = order_book_client or EastMoneyHttpClient(ORDER_BOOK_ENDPOINTS)
        self._trade_tape_client = trade_tape_client or EastMoneyHttpClient(TRADE_TAPE_ENDPOINTS)
        self._timeframe_mapping = timeframe_mapping
        self._capabilities = eastmoney_capabilities()

    def capabilities(self):
        return self._capabilities

    async def health(self) -> ProviderHealth:
        return ProviderHealth(
            provider_id=self.provider_id,
            available=True,
            checked_at=datetime.now(timezone.utc),
            message="configured",
        )

    async def fetch_bars(self, request: ProviderBarRequest) -> ProviderBarPage:
        # The public endpoint returns its complete currently exposed history
        # (which varies by timeframe) when asked for the bounded full window.
        # Do not truncate it here: the canonical query service owns the shared
        # 50,000-row safety boundary.
        if not 1 <= request.limit <= 50_000:
            raise HistoryRangeNotAvailableError("EastMoney historical request limit must be between 1 and 50000")
        klt = self._timeframe_mapping.resolve_provider_timeframe(self.provider_id, request.timeframe)
        response = await self._client.fetch_kline(
            {
                "secid": request.provider_symbol,
                "fields1": "f1,f2,f3,f4,f5,f6",
                "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
                "klt": klt,
                "fqt": self._adjustment_value(request.adjustment),
                "beg": "0",
                "end": "20500101",
                "lmt": str(max(5, request.limit)),
            }
        )
        data = response.payload.get("data") or {}
        rows = data.get("klines")
        if not isinstance(rows, list) or not all(isinstance(row, str) for row in rows):
            raise UpstreamSchemaInvalidError("EastMoney response does not contain data.klines")
        page = ProviderBarPage(
            provider_id=self.provider_id,
            provider_schema_version=self._capabilities.provider_schema_version,
            canonical_timeframe=request.timeframe,
            rows=tuple(rows),
            fetched_at=datetime.now(timezone.utc),
            observed_at=datetime.now(timezone.utc),
            provider_latency_ms=response.latency_ms,
            raw_response=response.raw_response,
            history_complete=len(rows) < 50_000,
        )
        return page

    async def fetch_watchlist_quotes(
        self, provider_symbols: tuple[str, ...]
    ) -> tuple[AshareWatchlistQuote, ...]:
        return await self._watchlist_client.fetch(provider_symbols)

    async def fetch_order_book(
        self, request: ProviderOrderBookRequest
    ) -> ProviderOrderBookPage:
        response = await self._order_book_client.fetch_stock_detail(
            {
                "secid": request.provider_symbol,
                "fields": _ORDER_BOOK_FIELDS,
                # EastMoney sends stock-detail prices as scaled integers unless
                # the public floating-point response flag is explicitly set.
                "fltt": "2",
                "invt": "2",
                # Match the public quote-detail page's response profile.  These
                # values do not bypass authentication or access restrictions.
                "wbp2u": "|0|0|0|web",
                "dect": "1",
            }
        )
        data = response.payload.get("data")
        if not isinstance(data, dict):
            raise UpstreamSchemaInvalidError("EastMoney order-book response has no data object")
        now = datetime.now(timezone.utc)
        return ProviderOrderBookPage(
            provider_id=self.provider_id,
            provider_schema_version=f"{self._capabilities.provider_schema_version}:order-book-v1",
            # EastMoney's A-share detail profile orders sell levels in f39..f31
            # and buy levels in f11..f19, with each price followed by quantity.
            bids=self._depth_levels(data, ((1, 11, 12), (2, 13, 14), (3, 15, 16), (4, 17, 18), (5, 19, 20))),
            asks=self._depth_levels(data, ((1, 39, 40), (2, 37, 38), (3, 35, 36), (4, 33, 34), (5, 31, 32))),
            fetched_at=now,
            observed_at=now,
            provider_latency_ms=response.latency_ms,
            raw_response=response.raw_response,
            last_price=_decimal_or_none(data.get("f43")),
        )

    async def fetch_trade_tape(
        self, request: ProviderTradeTapeRequest
    ) -> ProviderTradeTapePage:
        """Normalize EastMoney's public recent-print list without guessing side data."""

        response = await self._trade_tape_client.fetch_stock_detail(
            {
                "secid": request.provider_symbol,
                "fields1": "f1,f2,f3,f4,f5",
                "fields2": "f51,f52,f53,f54,f55",
                "pos": f"-{request.limit}",
                "wbp2u": "|0|0|0|web",
            }
        )
        data = response.payload.get("data")
        if not isinstance(data, dict):
            raise UpstreamSchemaInvalidError("EastMoney trade-tape response has no data object")
        now = datetime.now(timezone.utc)
        rows = data.get("details")
        return ProviderTradeTapePage(
            provider_id=self.provider_id,
            provider_schema_version=f"{self._capabilities.provider_schema_version}:trade-tape-v1",
            trades=self._trade_prints(rows, now, request.limit),
            fetched_at=now,
            observed_at=now,
            provider_latency_ms=response.latency_ms,
            raw_response=response.raw_response,
        )

    @staticmethod
    def _depth_levels(
        data: dict[str, object], field_map: tuple[tuple[int, int, int], ...]
    ) -> tuple[ProviderOrderBookLevel, ...]:
        levels: list[ProviderOrderBookLevel] = []
        for level, price_field, quantity_field in field_map:
            price = _decimal_or_none(data.get(f"f{price_field}"))
            quantity = _decimal_or_none(data.get(f"f{quantity_field}"))
            # The public endpoint omits unavailable levels entirely; a zero
            # level is not meaningful depth and must not be fabricated.
            if price is None or quantity is None or price <= 0 or quantity <= 0:
                continue
            levels.append(ProviderOrderBookLevel(level, price, quantity))
        return tuple(levels)

    @staticmethod
    def _trade_prints(
        rows: object, observed_at: datetime, limit: int
    ) -> tuple[ProviderTradePrint, ...]:
        """Convert documented detail rows: time, price, quantity, count, side."""

        if not isinstance(rows, list):
            return ()
        china_tz = timezone(timedelta(hours=8))
        local_day = observed_at.astimezone(china_tz).date()
        prints: list[ProviderTradePrint] = []
        for index, raw_row in enumerate(rows[:limit], start=1):
            if not isinstance(raw_row, str):
                continue
            fields = [field.strip() for field in raw_row.split(",")]
            if len(fields) < 3:
                continue
            try:
                trade_time = time.fromisoformat(fields[0])
            except ValueError:
                continue
            price = _decimal_or_none(fields[1])
            quantity = _decimal_or_none(fields[2])
            if price is None or price <= 0:
                continue
            direction = fields[4] if len(fields) > 4 else ""
            side = {
                "1": TradeSide.BUY,
                "2": TradeSide.SELL,
                "4": TradeSide.NEUTRAL,
            }.get(direction, TradeSide.UNKNOWN)
            prints.append(
                ProviderTradePrint(
                    sequence=index,
                    observed_at=datetime.combine(local_day, trade_time, tzinfo=china_tz).astimezone(timezone.utc),
                    price=price,
                    quantity=quantity if quantity is not None and quantity >= 0 else None,
                    side=side,
                )
            )
        return tuple(prints)

    @staticmethod
    def _adjustment_value(adjustment: Adjustment) -> str:
        return {
            Adjustment.NONE: "0",
            Adjustment.FORWARD: "1",
            Adjustment.BACKWARD: "2",
        }[adjustment]


def _decimal_or_none(value: object) -> Decimal | None:
    if value is None:
        return None
    try:
        text = str(value).strip()
        return Decimal(text) if text else None
    except (InvalidOperation, ValueError):
        return None
