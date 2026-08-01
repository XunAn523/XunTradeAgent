from __future__ import annotations

from datetime import datetime, timezone
from unittest import TestCase

from platforms.data_hub.adapters.repositories.postgres.market_calendar_repository import ChinaEquityCalendarReader
from platforms.data_hub.adapters.repositories.postgres.seeded_catalog_repository import SeededInstrumentCatalogRepository
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.market_data_provider import ProviderBarPage
from platforms.data_hub.transformers.eastmoney_kline_v1 import EastMoneyKlineV1Transformer


class EastMoneyTransformerTests(TestCase):
    def test_five_minute_label_is_interpreted_as_close_boundary(self) -> None:
        catalog = SeededInstrumentCatalogRepository()
        calendar_reader = ChinaEquityCalendarReader()
        instrument = self._run(catalog.get("EQUITY:CN.SSE:600519"))
        mapping = self._run(
            catalog.get_mapping("EQUITY:CN.SSE:600519", "eastmoney_public", datetime.now(timezone.utc))
        )
        calendar = self._run(calendar_reader.get_for_instrument("EQUITY:CN.SSE:600519"))
        page = ProviderBarPage(
            provider_id="eastmoney_public",
            provider_schema_version="eastmoney-kline-v1",
            canonical_timeframe=CanonicalTimeframe.M5,
            rows=("2026-07-31 09:35,100,101,102,99,1000,100000",),
            fetched_at=datetime.now(timezone.utc),
            observed_at=datetime.now(timezone.utc),
            provider_latency_ms=1,
            raw_response="{}",
        )

        bar = EastMoneyKlineV1Transformer().to_canonical(page, instrument, mapping, calendar)[0]

        self.assertEqual(bar.open_time.isoformat(), "2026-07-31T01:30:00+00:00")
        self.assertEqual(bar.close_time.isoformat(), "2026-07-31T01:35:00+00:00")
        self.assertEqual(str(bar.close), "101")

    @staticmethod
    def _run(awaitable):
        import asyncio

        return asyncio.run(awaitable)
