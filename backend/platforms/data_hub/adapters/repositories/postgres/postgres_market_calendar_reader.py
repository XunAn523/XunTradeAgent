from __future__ import annotations

import json
from datetime import time
from typing import Any
from zoneinfo import ZoneInfo

from platforms.data_hub.adapters.repositories.postgres.instrument_catalog_repository import (
    PostgresInstrumentCatalogRepository,
)
from platforms.data_hub.domain.market_calendar import MarketCalendar
from platforms.data_hub.ports.market_calendar_reader import MarketCalendarReader


class PostgresMarketCalendarReader(MarketCalendarReader):
    """Builds an A-share session calendar from the versioned PostgreSQL reference row."""

    def __init__(self, catalog: PostgresInstrumentCatalogRepository) -> None:
        self._catalog = catalog

    async def get_for_instrument(self, instrument_id: str) -> MarketCalendar:
        row = await self._catalog.fetch_calendar_row(instrument_id)
        if row is None:
            raise ValueError(f"No effective market calendar for '{instrument_id}'")
        sessions = _parse_sessions(row["sessions"])
        return MarketCalendar(
            calendar_id=row["calendar_id"],
            timezone=ZoneInfo(row["timezone"]),
            morning_open=_parse_time(sessions, "morning_open"),
            morning_close=_parse_time(sessions, "morning_close"),
            afternoon_open=_parse_time(sessions, "afternoon_open"),
            afternoon_close=_parse_time(sessions, "afternoon_close"),
        )


def _parse_time(sessions: dict[str, Any], key: str) -> time:
    value = sessions.get(key)
    if not isinstance(value, str):
        raise ValueError(f"market calendar session '{key}' is missing")
    return time.fromisoformat(value)


def _parse_sessions(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, dict):
        raise ValueError("market calendar sessions must be a JSON object")
    return value
