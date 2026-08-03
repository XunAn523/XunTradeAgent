from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from platforms.data_hub.domain.canonical_market_bar import BarSource, CanonicalMarketBar
from platforms.data_hub.domain.instrument import Instrument
from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.quality import QualityStatus
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.domain.timeframe import CanonicalTimeframe, INTRADAY_TIMEFRAMES
from platforms.data_hub.ports.market_data_provider import ProviderBarPage
from platforms.data_hub.transformers.canonical_validator import validate_bar
from platforms.shared.kernel.errors import UpstreamSchemaInvalidError


class EastMoneyKlineV1Transformer:
    provider_id = "eastmoney_public"
    transformer_version = "eastmoney-kline-v1"
    data_kind = MarketDataKind.BAR

    def to_canonical(
        self,
        page: ProviderBarPage,
        instrument: Instrument,
        mapping: SymbolMapping,
        calendar: MarketCalendar,
    ) -> list[CanonicalMarketBar]:
        bars_by_close_time: dict[datetime, CanonicalMarketBar] = {}
        for row in page.rows:
            bar = self._to_bar(row, page, instrument, mapping, calendar)
            previous = bars_by_close_time.get(bar.close_time)
            if previous is not None and previous != bar:
                raise UpstreamSchemaInvalidError("EastMoney K-line contains conflicting duplicate timestamps")
            bars_by_close_time[bar.close_time] = bar
        return sorted(bars_by_close_time.values(), key=lambda bar: bar.close_time)

    def _to_bar(
        self,
        row: str,
        page: ProviderBarPage,
        instrument: Instrument,
        mapping: SymbolMapping,
        calendar: MarketCalendar,
    ) -> CanonicalMarketBar:
        fields = [part.strip() for part in row.split(",")]
        if len(fields) < 7:
            raise UpstreamSchemaInvalidError("EastMoney K-line row has fewer than seven fields")
        try:
            label = fields[0]
            close_local, open_local = self._resolve_boundaries(label, page, calendar)
            open_price, close_price, high_price, low_price = (Decimal(fields[index]) for index in (1, 2, 3, 4))
            volume = Decimal(fields[5])
            turnover = Decimal(fields[6])
        except (InvalidOperation, ValueError) as exc:
            raise UpstreamSchemaInvalidError("EastMoney K-line contains an invalid decimal or timestamp") from exc

        now_local = datetime.now(calendar.timezone)
        is_closed = close_local <= now_local - timedelta(seconds=3)
        quality = QualityStatus.AVAILABLE if is_closed else QualityStatus.PRELIMINARY
        bar = CanonicalMarketBar(
            instrument_id=instrument.instrument_id,
            timeframe=self._timeframe_from_page(page),
            open_time=open_local.astimezone(timezone.utc),
            close_time=close_local.astimezone(timezone.utc),
            open=open_price,
            high=high_price,
            low=low_price,
            close=close_price,
            volume=volume,
            turnover=turnover,
            price_currency=instrument.quote_currency,
            price_basis="LAST",
            volume_unit=instrument.volume_unit,
            is_closed=is_closed,
            source=BarSource(
                provider_id=page.provider_id,
                provider_schema_version=page.provider_schema_version,
                mapping_version=mapping.mapping_version,
                transformer_version=self.transformer_version,
            ),
            quality_status=quality,
        )
        return validate_bar(bar)

    def _timeframe_from_page(self, page: ProviderBarPage) -> CanonicalTimeframe:
        timeframe = getattr(page, "canonical_timeframe", None)
        if not isinstance(timeframe, CanonicalTimeframe):
            raise UpstreamSchemaInvalidError("Provider page is missing canonical timeframe")
        return timeframe

    def _resolve_boundaries(
        self,
        label: str,
        page: ProviderBarPage,
        calendar: MarketCalendar,
    ) -> tuple[datetime, datetime]:
        timeframe = self._timeframe_from_page(page)
        try:
            if timeframe in INTRADAY_TIMEFRAMES:
                close_local = datetime.strptime(label, "%Y-%m-%d %H:%M").replace(tzinfo=calendar.timezone)
                return close_local, calendar.close_boundary_to_open(close_local, timeframe)
            end_date = datetime.strptime(label[:10], "%Y-%m-%d").date()
        except ValueError as exc:
            raise UpstreamSchemaInvalidError("EastMoney K-line time label does not match expected format") from exc

        close_local = calendar.close_time_for_daily_label(end_date)
        if timeframe == CanonicalTimeframe.D1:
            return close_local, calendar.close_boundary_to_open(close_local, timeframe)
        if timeframe == CanonicalTimeframe.MONTH1:
            cursor = end_date.replace(day=1)
            while not calendar.is_weekday(cursor):
                cursor += timedelta(days=1)
            return close_local, datetime.combine(cursor, calendar.morning_open, calendar.timezone)
        raise UpstreamSchemaInvalidError(f"Unsupported EastMoney timeframe: {timeframe.value}")
