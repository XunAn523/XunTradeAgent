from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from platforms.data_hub.domain.timeframe import CanonicalTimeframe, INTRADAY_TIMEFRAMES


SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


@dataclass(frozen=True, slots=True)
class MarketCalendar:
    calendar_id: str
    timezone: ZoneInfo = SHANGHAI_TZ
    morning_open: time = time(9, 30)
    morning_close: time = time(11, 30)
    afternoon_open: time = time(13, 0)
    afternoon_close: time = time(15, 0)
    apply_china_equity_lunch_break: bool = True

    def is_weekday(self, value: date) -> bool:
        return value.weekday() < 5

    def close_boundary_to_open(self, close_local: datetime, timeframe: CanonicalTimeframe) -> datetime:
        """Return the calendar-aware open boundary for an EastMoney close label."""
        if timeframe not in INTRADAY_TIMEFRAMES:
            return datetime.combine(close_local.date(), self.morning_open, self.timezone)
        minutes = {
            CanonicalTimeframe.M1: 1,
            CanonicalTimeframe.M5: 5,
            CanonicalTimeframe.M15: 15,
            CanonicalTimeframe.M30: 30,
            CanonicalTimeframe.H1: 60,
        }[timeframe]
        candidate = close_local - timedelta(minutes=minutes)
        if self.apply_china_equity_lunch_break and candidate.time() == time(12, 0):
            candidate = candidate.replace(hour=11, minute=30)
        return candidate

    def close_time_for_daily_label(self, value: date) -> datetime:
        return datetime.combine(value, self.afternoon_close, self.timezone)

    def expected_hour_closes(self, value: date) -> tuple[datetime, ...]:
        return tuple(
            datetime.combine(value, boundary, self.timezone)
            for boundary in (time(10, 30), time(11, 30), time(14, 0), time(15, 0))
        )
