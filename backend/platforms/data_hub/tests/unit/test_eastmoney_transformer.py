from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from unittest import TestCase

from platforms.data_hub.adapters.repositories.postgres.market_calendar_repository import ChinaEquityCalendarReader
from platforms.data_hub.adapters.repositories.postgres.seeded_catalog_repository import SeededInstrumentCatalogRepository
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.domain.instrument import AssetClass
from platforms.shared.kernel.errors import UpstreamSchemaInvalidError
from platforms.data_hub.ports.market_data_provider import ProviderBarPage
from platforms.data_hub.transformers.eastmoney_kline_v1 import EastMoneyKlineV1Transformer


class EastMoneyTransformerTests(TestCase):
    def test_ashare_lots_are_converted_once_and_turnover_is_preserved(self) -> None:
        catalog = SeededInstrumentCatalogRepository()
        now = datetime.now(timezone.utc)
        instrument = self._run(catalog.get("EQUITY:CN.SSE:600519"))
        mapping = self._run(catalog.get_mapping(instrument.instrument_id, "eastmoney_public", now))
        calendar = self._run(ChinaEquityCalendarReader().get_for_instrument(instrument.instrument_id))
        transformer = EastMoneyKlineV1Transformer()
        for timeframe, row, shares in [
            (CanonicalTimeframe.M1, "2026-12-25 15:00,1532.14,1531.49,1532.14,1531.49,178,27260522", 17800),
            (CanonicalTimeframe.D1, "2026-12-25,1518.75,1531.49,1537.70,1518.00,20681,3166580645", 2068100),
        ]:
            page = ProviderBarPage("eastmoney_public", "eastmoney-kline-v1", timeframe, (row,), now, now, 1, "{}")
            bar = transformer.to_canonical(page, instrument, mapping, calendar)[0]
            self.assertEqual(bar.volume, shares)
            self.assertEqual(bar.volume_unit, "SHARE")
            self.assertEqual(bar.turnover, Decimal(row.split(",")[6]))
            self.assertLessEqual(bar.low, bar.turnover / shares)
            self.assertGreaterEqual(bar.high, bar.turnover / shares)
            self.assertEqual(bar.source.transformer_version, "eastmoney-kline-v2")
            self.assertEqual(bar.source.provider_schema_version, "eastmoney-kline-v1")
            self.assertEqual(bar.source.mapping_version, mapping.mapping_version)
        for other in (replace(instrument, asset_class=AssetClass.FUND), replace(instrument, symbol="900901"),
                      replace(instrument, volume_unit="LOT"), replace(instrument, venue_id="US.NASDAQ")):
            self.assertEqual(transformer.to_canonical(page, other, mapping, calendar)[0].volume, 20681)
        with self.assertRaises(UpstreamSchemaInvalidError):
            transformer.to_canonical(page, instrument, replace(mapping, provider_symbol="0.000001"), calendar)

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
