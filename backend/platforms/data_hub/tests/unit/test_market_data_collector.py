from __future__ import annotations

from unittest import IsolatedAsyncioTestCase

from platforms.data_hub.application.market_data_collector import (
    CollectionPriority,
    MarketDataCollector,
)
from platforms.data_hub.domain.market_query import BarQuery
from platforms.data_hub.domain.timeframe import CanonicalTimeframe


class MarketDataCollectorTests(IsolatedAsyncioTestCase):
    async def test_interactive_chart_collection_runs_before_background_quote_refresh(self) -> None:
        collector = MarketDataCollector(None, None, None, None)  # type: ignore[arg-type]
        await collector.request_watchlist_quotes()
        await collector.request_bars(
            BarQuery(
                provider_id="eastmoney_public",
                instrument_id="EQUITY:CN.SSE:600519",
                timeframe=CanonicalTimeframe.D1,
                limit=1_200,
            ),
            priority=CollectionPriority.INTERACTIVE,
        )

        priority, _, first = await collector._queue.get()
        self.assertEqual(priority, int(CollectionPriority.INTERACTIVE))
        self.assertEqual(first.kind, "bars")
        collector._queue.task_done()

        priority, _, second = await collector._queue.get()
        self.assertEqual(priority, int(CollectionPriority.BACKGROUND))
        self.assertEqual(second.kind, "watchlist-quotes")
        collector._queue.task_done()
