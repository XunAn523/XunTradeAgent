"""Lossless normalizer for reviewed public-web OHLCV row adapters."""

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


class DelimitedOhlcvV1Transformer:
    """Converts ``time,open,close,high,low,volume,turnover`` rows.

    Provider adapters retain their original response in ``raw_response`` and
    emit this compact intermediate representation only after reviewing their
    schema.  Empty volume/turnover fields remain ``None`` rather than being
    fabricated as zero.
    """

    data_kind = MarketDataKind.BAR

    def __init__(self, provider_id: str, transformer_version: str) -> None:
        self.provider_id = provider_id
        self.transformer_version = transformer_version

    def to_canonical(
        self,
        page: ProviderBarPage,
        instrument: Instrument,
        mapping: SymbolMapping,
        calendar: MarketCalendar,
    ) -> list[CanonicalMarketBar]:
        values: dict[datetime, CanonicalMarketBar] = {}
        for row in page.rows:
            bar = self._to_bar(row, page, instrument, mapping, calendar)
            if bar.close_time in values and values[bar.close_time] != bar:
                raise UpstreamSchemaInvalidError("Public OHLCV response contains conflicting timestamps")
            values[bar.close_time] = bar
        return sorted(values.values(), key=lambda item: item.close_time)

    def _to_bar(
        self,
        row: str,
        page: ProviderBarPage,
        instrument: Instrument,
        mapping: SymbolMapping,
        calendar: MarketCalendar,
    ) -> CanonicalMarketBar:
        fields = [part.strip() for part in row.split(",")]
        if len(fields) < 5:
            raise UpstreamSchemaInvalidError("Public OHLCV row has fewer than five fields")
        timeframe = page.canonical_timeframe
        try:
            close_local, open_local = self._boundaries(fields[0], timeframe, calendar)
            open_price = Decimal(fields[1])
            close_price = Decimal(fields[2])
            high_price = Decimal(fields[3])
            low_price = Decimal(fields[4])
            volume = self._optional_decimal(fields[5] if len(fields) > 5 else "")
            turnover = self._optional_decimal(fields[6] if len(fields) > 6 else "")
        except (InvalidOperation, ValueError) as exc:
            raise UpstreamSchemaInvalidError("Public OHLCV row contains an invalid timestamp or decimal") from exc
        is_closed = close_local <= datetime.now(calendar.timezone) - timedelta(seconds=3)
        return validate_bar(
            CanonicalMarketBar(
                instrument_id=instrument.instrument_id,
                timeframe=timeframe,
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
                quality_status=QualityStatus.AVAILABLE if is_closed else QualityStatus.PRELIMINARY,
            )
        )

    @staticmethod
    def _optional_decimal(value: str) -> Decimal | None:
        return Decimal(value) if value else None

    @staticmethod
    def _boundaries(
        label: str,
        timeframe: CanonicalTimeframe,
        calendar: MarketCalendar,
    ) -> tuple[datetime, datetime]:
        try:
            if timeframe in INTRADAY_TIMEFRAMES:
                close_local = datetime.strptime(label[:16], "%Y-%m-%d %H:%M").replace(tzinfo=calendar.timezone)
                return close_local, calendar.close_boundary_to_open(close_local, timeframe)
            end_date = datetime.strptime(label[:10], "%Y-%m-%d").date()
        except ValueError as exc:
            raise UpstreamSchemaInvalidError("Public OHLCV time label has an unsupported format") from exc
        close_local = calendar.close_time_for_daily_label(end_date)
        if timeframe is CanonicalTimeframe.D1:
            return close_local, calendar.close_boundary_to_open(close_local, timeframe)
        if timeframe is CanonicalTimeframe.MONTH1:
            start = end_date.replace(day=1)
            return close_local, datetime.combine(start, calendar.morning_open, calendar.timezone)
        raise UpstreamSchemaInvalidError(f"Unsupported public OHLCV timeframe: {timeframe.value}")
