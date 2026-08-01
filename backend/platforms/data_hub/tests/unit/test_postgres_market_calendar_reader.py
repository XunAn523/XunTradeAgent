from __future__ import annotations

from unittest import IsolatedAsyncioTestCase

from platforms.data_hub.adapters.repositories.postgres.postgres_market_calendar_reader import (
    PostgresMarketCalendarReader,
)


class _CatalogStub:
    async def fetch_calendar_row(self, _: str):
        return {
            "calendar_id": "CN.EQUITY.REGULAR.V1",
            "timezone": "Asia/Shanghai",
            "sessions": (
                '{"morning_open":"09:30","morning_close":"11:30",'
                '"afternoon_open":"13:00","afternoon_close":"15:00"}'
            ),
        }


class PostgresMarketCalendarReaderTests(IsolatedAsyncioTestCase):
    async def test_reads_jsonb_reference_data_without_assuming_driver_codec(self) -> None:
        reader = PostgresMarketCalendarReader(_CatalogStub())  # type: ignore[arg-type]

        calendar = await reader.get_for_instrument("EQUITY:CN.SSE:600519")

        self.assertEqual(calendar.calendar_id, "CN.EQUITY.REGULAR.V1")
        self.assertEqual(calendar.timezone.key, "Asia/Shanghai")
        self.assertEqual(calendar.morning_open.isoformat(), "09:30:00")
        self.assertEqual(calendar.afternoon_close.isoformat(), "15:00:00")
