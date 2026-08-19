"""Single-worker crawler queue for cache-backed public market data."""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from dataclasses import dataclass
from enum import IntEnum

from platforms.data_hub.application.manage_watchlist import ManageWatchlist
from platforms.data_hub.application.query_bars import MarketQueryService
from platforms.data_hub.application.query_order_book import OrderBookQueryService
from platforms.data_hub.application.query_trade_tape import TradeTapeQueryService
from platforms.data_hub.domain.market_query import BarQuery, CachePolicy


logger = logging.getLogger(__name__)


class CollectionPriority(IntEnum):
    """One bounded crawler, with foreground rendering kept responsive."""

    INTERACTIVE = 0
    DETAIL = 1
    BACKGROUND = 2


@dataclass(frozen=True, slots=True)
class _CollectionJob:
    key: str
    kind: str
    priority: CollectionPriority = CollectionPriority.BACKGROUND
    bars_query: BarQuery | None = None
    provider_id: str | None = None
    instrument_id: str | None = None
    trade_tape_limit: int | None = None


class MarketDataCollector:
    """Collects public-web data sequentially; readers are cache-only.

    The queue is deliberately single-worker.  It gives one bounded crawler
    owner to all page subscriptions and prevents browser refreshes from
    becoming parallel upstream requests.
    """

    def __init__(
        self,
        query_bars: MarketQueryService,
        query_order_book: OrderBookQueryService,
        query_trade_tape: TradeTapeQueryService,
        watchlist: ManageWatchlist,
    ) -> None:
        self._query_bars = query_bars
        self._query_order_book = query_order_book
        self._query_trade_tape = query_trade_tape
        self._watchlist = watchlist
        # Public-web collection stays single-worker to protect request budgets.
        # A priority queue makes a just-selected chart render before deferred
        # watchlist refreshes or depth/tape collection already waiting in line.
        self._queue: asyncio.PriorityQueue[tuple[int, int, _CollectionJob]] = asyncio.PriorityQueue()
        self._queue_sequence = 0
        self._pending: set[str] = set()
        self._pending_guard = asyncio.Lock()
        self._worker: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._worker is None or self._worker.done():
            self._worker = asyncio.create_task(self._run(), name="market-data-collector")

    async def close(self) -> None:
        if self._worker is None:
            return
        self._worker.cancel()
        with suppress(asyncio.CancelledError):
            await self._worker
        self._worker = None

    async def request_bars(
        self,
        query: BarQuery,
        *,
        priority: CollectionPriority = CollectionPriority.INTERACTIVE,
    ) -> None:
        refresh_query = BarQuery(
            provider_id=query.provider_id,
            instrument_id=query.instrument_id,
            timeframe=query.timeframe,
            adjustment=query.adjustment,
            limit=query.limit,
            include_forming=query.include_forming,
            cache_policy=CachePolicy.REFRESH,
        )
        await self._enqueue(
            _CollectionJob(
                key=(
                    f"bars:{query.provider_id}:{query.instrument_id}:{query.timeframe.value}:"
                    f"{query.adjustment.value}:{query.limit}:{query.include_forming}"
                ),
                kind="bars",
                priority=priority,
                bars_query=refresh_query,
            )
        )

    async def request_order_book(self, provider_id: str, instrument_id: str) -> None:
        await self._enqueue(
            _CollectionJob(
                key=f"order-book:{provider_id}:{instrument_id}",
                kind="order-book",
                priority=CollectionPriority.DETAIL,
                provider_id=provider_id,
                instrument_id=instrument_id,
            )
        )

    async def request_trade_tape(
        self, provider_id: str, instrument_id: str, limit: int
    ) -> None:
        await self._enqueue(
            _CollectionJob(
                key=f"trade-tape:{provider_id}:{instrument_id}:{limit}",
                kind="trade-tape",
                priority=CollectionPriority.DETAIL,
                provider_id=provider_id,
                instrument_id=instrument_id,
                trade_tape_limit=limit,
            )
        )

    async def request_watchlist_quotes(self) -> None:
        await self._enqueue(
            _CollectionJob(
                key="watchlist-quotes",
                kind="watchlist-quotes",
                priority=CollectionPriority.BACKGROUND,
            )
        )

    async def _enqueue(self, job: _CollectionJob) -> None:
        async with self._pending_guard:
            if job.key in self._pending:
                return
            self._pending.add(job.key)
            self._queue_sequence += 1
            await self._queue.put((int(job.priority), self._queue_sequence, job))

    async def _run(self) -> None:
        while True:
            _, _, job = await self._queue.get()
            try:
                if job.kind == "bars" and job.bars_query is not None:
                    await self._query_bars.execute(job.bars_query, allow_refresh=True)
                elif (
                    job.kind == "order-book"
                    and job.provider_id is not None
                    and job.instrument_id is not None
                ):
                    await self._query_order_book.collect(job.provider_id, job.instrument_id)
                elif (
                    job.kind == "trade-tape"
                    and job.provider_id is not None
                    and job.instrument_id is not None
                    and job.trade_tape_limit is not None
                ):
                    await self._query_trade_tape.collect(
                        job.provider_id, job.instrument_id, job.trade_tape_limit
                    )
                elif job.kind == "watchlist-quotes":
                    await self._watchlist.collect_quotes()
            except Exception:
                logger.warning(
                    "market-data collector job failed",
                    exc_info=True,
                    extra={"job_kind": job.kind, "job_key": job.key},
                )
            finally:
                async with self._pending_guard:
                    self._pending.discard(job.key)
                self._queue.task_done()
