from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import re

from platforms.data_hub.domain.canonical_market_bar import BarSource, CanonicalMarketBar
from platforms.data_hub.domain.instrument import AssetClass, Instrument
from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.quality import QualityStatus
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.domain.timeframe import CanonicalTimeframe, INTRADAY_TIMEFRAMES
from platforms.data_hub.ports.market_data_provider import ProviderBarPage
from platforms.data_hub.transformers.canonical_validator import validate_bar
from platforms.shared.kernel.errors import UpstreamSchemaInvalidError


_A_SHARE = {
    "CN.SSE": ("1", re.compile(r"(?:600|601|603|605|688)[0-9]{3}")),
    "CN.SZSE": ("0", re.compile(r"(?:000|001|002|003|300|301)[0-9]{3}")),
    "CN.BSE": ("0", re.compile(r"(?:43|83|87|88|92)[0-9]{4}")),
}


def _volume_multiplier(page: ProviderBarPage, instrument: Instrument, mapping: SymbolMapping) -> int:
    # EastMoney f56 is in lots for mainland A-shares. Never infer the unit
    # from turnover/close, which can differ for adjusted or aggregated bars.
    source = _A_SHARE.get(instrument.venue_id)
    if not (instrument.asset_class == AssetClass.EQUITY and instrument.volume_unit == "SHARE"
            and instrument.quote_currency == "CNY" and source and source[1].fullmatch(instrument.symbol)):
        return 1
    if (mapping.provider_id != page.provider_id or mapping.instrument_id != instrument.instrument_id
            or mapping.provider_symbol != f"{source[0]}.{instrument.symbol}"
            or instrument.instrument_id != Instrument.build_id(AssetClass.EQUITY, instrument.venue_id, instrument.symbol)):
        raise UpstreamSchemaInvalidError("EastMoney A-share symbol mapping mismatch")
    return 100


class EastMoneyKlineV1Transformer:
    provider_id = "eastmoney_public"
    provider_schema_version = "eastmoney-kline-v1"
    transformer_version = "eastmoney-kline-v2"
    data_kind = MarketDataKind.BAR

    def to_canonical(
        self,
        page: ProviderBarPage,
        instrument: Instrument,
        mapping: SymbolMapping,
        calendar: MarketCalendar,
    ) -> list[CanonicalMarketBar]:
        bars_by_close_time: dict[datetime, CanonicalMarketBar] = {}
        if page.provider_id != self.provider_id or page.provider_schema_version != self.provider_schema_version:
            raise UpstreamSchemaInvalidError("Unexpected EastMoney K-line source or schema")
        volume_multiplier = _volume_multiplier(page, instrument, mapping)
        for row in page.rows:
            bar = self._to_bar(row, page, instrument, mapping, calendar, volume_multiplier)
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
        volume_multiplier: int,
    ) -> CanonicalMarketBar:
        fields = [part.strip() for part in row.split(",")]
        if len(fields) < 7:
            raise UpstreamSchemaInvalidError("EastMoney K-line row has fewer than seven fields")
        try:
            label = fields[0]
            close_local, open_local = self._resolve_boundaries(label, page, calendar)
            open_price, close_price, high_price, low_price = (Decimal(fields[index]) for index in (1, 2, 3, 4))
            volume = Decimal(fields[5]) * volume_multiplier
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
