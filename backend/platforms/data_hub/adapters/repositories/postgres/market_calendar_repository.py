from __future__ import annotations

from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.ports.market_calendar_reader import MarketCalendarReader


class ChinaEquityCalendarReader(MarketCalendarReader):
    """MVP calendar for normal A-share sessions; holiday import is the next reference-data task."""

    def __init__(self) -> None:
        self._calendar = MarketCalendar(calendar_id="CN.EQUITY.REGULAR.V1")

    async def get_for_instrument(self, instrument_id: str) -> MarketCalendar:
        if not instrument_id.startswith("EQUITY:CN."):
            raise ValueError(f"No MVP market calendar for '{instrument_id}'")
        return self._calendar
