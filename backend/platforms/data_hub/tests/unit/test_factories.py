from __future__ import annotations

from unittest import TestCase

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_data_kind import MarketDataKind
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.factories.format_transformer_factory import (
    FormatTransformerFactory,
    TransformerRegistration,
)
from platforms.data_hub.factories.timeframe_mapping_factory import TimeframeMappingFactory


class FakeFutureBarTransformer:
    provider_id = "future_provider"
    transformer_version = "future-bar-v1"
    data_kind = MarketDataKind.BAR


class FakeFutureQuoteTransformer:
    provider_id = "future_provider"
    transformer_version = "future-quote-v1"
    data_kind = MarketDataKind.QUOTE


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


class FormatTransformerFactoryTests(TestCase):
    def test_registers_other_asset_and_payload_kinds_without_affecting_a_shares(self) -> None:
        bar_converter = FakeFutureBarTransformer()
        quote_converter = FakeFutureQuoteTransformer()
        factory = FormatTransformerFactory(
            [
                TransformerRegistration(AssetClass.FUTURE, MarketDataKind.BAR, bar_converter),
                TransformerRegistration(AssetClass.FUTURE, MarketDataKind.QUOTE, quote_converter),
            ]
        )

        self.assertIs(
            factory.resolve(
                "future_provider",
                AssetClass.FUTURE,
                MarketDataKind.QUOTE,
                "future-quote-v1",
            ),
            quote_converter,
        )
        self.assertIs(
            factory.resolve_bar("future_provider", AssetClass.FUTURE, "future-bar-v1"),
            bar_converter,
        )

    def test_rejects_registration_with_conflicting_payload_kind(self) -> None:
        with self.assertRaises(ValueError):
            FormatTransformerFactory(
                [
                    TransformerRegistration(
                        AssetClass.FUTURE,
                        MarketDataKind.QUOTE,
                        FakeFutureBarTransformer(),
                    )
                ]
            )
