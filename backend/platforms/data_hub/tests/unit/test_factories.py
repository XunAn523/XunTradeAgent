from __future__ import annotations

from unittest import TestCase

from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.factories.timeframe_mapping_factory import TimeframeMappingFactory


class TimeframeMappingFactoryTests(TestCase):
    def test_rejects_duplicate_registration(self) -> None:
        factory = TimeframeMappingFactory()

        with self.assertRaises(ValueError):
            factory.register("eastmoney_public", CanonicalTimeframe.M5, "5")

    def test_resolves_eastmoney_native_period(self) -> None:
        factory = TimeframeMappingFactory()

        self.assertEqual(
            factory.resolve_provider_timeframe("eastmoney_public", CanonicalTimeframe.MONTH1),
            "103",
        )
