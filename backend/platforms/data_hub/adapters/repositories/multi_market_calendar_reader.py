"""Fallback calendars for public display-only providers.

Exchange-grade calendars remain reference data in PostgreSQL.  These bounded
fallbacks only make public-web market charts usable before a venue's calendar
has been onboarded to the reference-data pipeline.
"""

from __future__ import annotations

from datetime import time
from zoneinfo import ZoneInfo

from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.ports.market_calendar_reader import MarketCalendarReader


class MultiMarketCalendarReader:
    def __init__(self, primary: MarketCalendarReader) -> None:
        self._primary = primary

    async def get_for_instrument(self, instrument_id: str) -> MarketCalendar:
        try:
            return await self._primary.get_for_instrument(instrument_id)
        except ValueError:
            return self._fallback_for(instrument_id)

    @staticmethod
    def _fallback_for(instrument_id: str) -> MarketCalendar:
        if instrument_id.startswith("EQUITY:US."):
            return MarketCalendar(
                calendar_id="US.EQUITY.PUBLIC.DISPLAY.V1",
                timezone=ZoneInfo("America/New_York"),
                morning_open=time(9, 30),
                morning_close=time(16, 0),
                afternoon_open=time(9, 30),
                afternoon_close=time(16, 0),
                apply_china_equity_lunch_break=False,
            )
        if instrument_id.startswith("FX_SPOT:"):
            return MarketCalendar(
                calendar_id="FX.OTC.PUBLIC.DISPLAY.V1",
                timezone=ZoneInfo("Asia/Shanghai"),
                morning_open=time(0, 0),
                morning_close=time(23, 59),
                afternoon_open=time(0, 0),
                afternoon_close=time(23, 59),
                apply_china_equity_lunch_break=False,
            )
        if instrument_id.startswith("FUTURE:CN."):
            return MarketCalendar(
                calendar_id="CN.FUTURES.PUBLIC.DISPLAY.V1",
                timezone=ZoneInfo("Asia/Shanghai"),
                morning_open=time(9, 0),
                morning_close=time(15, 0),
                afternoon_open=time(9, 0),
                afternoon_close=time(15, 0),
                apply_china_equity_lunch_break=False,
            )
        raise ValueError(f"No public display calendar for '{instrument_id}'")
