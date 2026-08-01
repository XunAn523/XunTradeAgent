from __future__ import annotations

from collections import defaultdict
from datetime import timezone
from decimal import Decimal
from typing import Iterable

from platforms.data_hub.domain.canonical_market_bar import BarSource, CanonicalMarketBar
from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.domain.quality import QualityStatus
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


def derive_4h_bars(
    hourly_bars: tuple[CanonicalMarketBar, ...],
    calendar: MarketCalendar,
    include_forming: bool,
) -> tuple[CanonicalMarketBar, ...]:
    groups: dict[object, list[CanonicalMarketBar]] = defaultdict(list)
    for bar in hourly_bars:
        groups[bar.close_time.astimezone(calendar.timezone).date()].append(bar)

    derived: list[CanonicalMarketBar] = []
    for trading_date, bars in groups.items():
        ordered = sorted(bars, key=lambda value: value.close_time)
        expected = set(calendar.expected_hour_closes(trading_date))
        actual = {value.close_time.astimezone(calendar.timezone) for value in ordered}
        complete = expected.issubset(actual) and len(ordered) >= 4 and all(bar.is_closed for bar in ordered)
        if not complete and not include_forming:
            continue
        relevant = ordered[-4:] if complete else ordered
        if not relevant:
            continue
        source_bar = relevant[-1]
        derived.append(
            CanonicalMarketBar(
                instrument_id=source_bar.instrument_id,
                timeframe=CanonicalTimeframe.H4,
                open_time=relevant[0].open_time,
                close_time=(
                    calendar.close_time_for_daily_label(trading_date).astimezone(timezone.utc)
                    if not complete
                    else relevant[-1].close_time
                ),
                open=relevant[0].open,
                high=max(bar.high for bar in relevant),
                low=min(bar.low for bar in relevant),
                close=relevant[-1].close,
                volume=_sum_optional(bar.volume for bar in relevant),
                turnover=_sum_optional(bar.turnover for bar in relevant),
                price_currency=source_bar.price_currency,
                price_basis=source_bar.price_basis,
                volume_unit=source_bar.volume_unit,
                is_closed=complete,
                source=BarSource(
                    provider_id=source_bar.source.provider_id,
                    provider_schema_version=source_bar.source.provider_schema_version,
                    mapping_version=source_bar.source.mapping_version,
                    transformer_version="derived-4h-v1",
                ),
                quality_status=QualityStatus.AVAILABLE if complete else QualityStatus.PRELIMINARY,
                derived_from_timeframe=CanonicalTimeframe.H1,
            )
        )
    return tuple(sorted(derived, key=lambda bar: bar.close_time))


def _sum_optional(values: Iterable[Decimal | None]) -> Decimal | None:
    materialized = list(values)
    if any(value is None for value in materialized):
        return None
    return sum(materialized, Decimal("0"))
