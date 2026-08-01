from __future__ import annotations

from typing import Protocol

from platforms.data_hub.domain.market_calendar import MarketCalendar


class MarketCalendarReader(Protocol):
    async def get_for_instrument(self, instrument_id: str) -> MarketCalendar: ...
