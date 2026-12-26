"""Single-worker crawler queue for cache-backed public market data."""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from dataclasses import asdict,dataclass
import os
import time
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
        self._dispatch=None
        self._analytics=None
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
            from platforms.shared.runtime.database import resolve_database_url
            self._dispatch=DispatchRepository(resolve_database_url())
            from platforms.shared.adapters.analytics import AnalyticsStore
            self._analytics=AnalyticsStore(resolve_database_url())

    async def start(self) -> None:
        if self._dispatch is not None:
            from platforms.data_hub.application.watchlist_sampling import follow_watchlist
            if self._worker is None and os.getenv("WATCHLIST_SAMPLING_ENABLED", "1") == "1":
                self._worker = asyncio.create_task(follow_watchlist(self), name="public-watchlist-sampling")
            return
        if self._worker is None or self._worker.done():
            self._worker = asyncio.create_task(self._run(), name="market-data-collector")

    async def close(self) -> None:
        if self._worker is not None:
            self._worker.cancel()
            with suppress(asyncio.CancelledError):
                await self._worker
            self._worker = None
        if self._analytics is not None:
            await self._analytics.close()
        if self._dispatch is not None:
            await self._dispatch.close()

    async def sample(self, provider: str, instrument: str, slot: int, *, tape: bool):
        for kind in (("order-book", "trade-tape") if tape else ("order-book",)):
            key = f"sample:{provider}:{instrument}:{kind}:{slot}"
            job = _CollectionJob(key, kind, provider_id=provider, instrument_id=instrument,
                                 trade_tape_limit=10000 if kind == "trade-tape" else None)
            await self._enqueue(job, request_identity=key)

    async def request_bars(
        self,
        query: BarQuery,
        *,
        priority: CollectionPriority = CollectionPriority.INTERACTIVE,
        request_identity: str | None = None,
    ) -> str | None:
        refresh_query = BarQuery(
            provider_id=query.provider_id,
            instrument_id=query.instrument_id,
            timeframe=query.timeframe,
            adjustment=query.adjustment,
            limit=query.limit,
            include_forming=query.include_forming,
            cache_policy=CachePolicy.REFRESH,
        )
        return await self._enqueue(
            _CollectionJob(
                key=(
                    f"bars:{query.provider_id}:{query.instrument_id}:{query.timeframe.value}:"
                    f"{query.adjustment.value}:{query.limit}:{query.include_forming}"
                ),
                kind="bars",
                priority=priority,
                bars_query=refresh_query,
            ), request_identity=request_identity,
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

    async def _enqueue(self, job: _CollectionJob, *, request_identity: str | None = None) -> str | None:
        if request_identity is not None and (not request_identity.strip() or len(request_identity)>160):
            raise ValueError('A stable collection identity must be nonblank and bounded')
        if self._dispatch is not None:
            kind={CollectionPriority.INTERACTIVE:'market-interactive',CollectionPriority.DETAIL:'market-detail',CollectionPriority.BACKGROUND:'market-background'}[job.priority]
            if request_identity is not None:
                # Workflows and watchlist slots own their idempotency boundary.
                return await self._dispatch.enqueue(kind, job.key, request_identity, asdict(job))
            return await self._dispatch.enqueue_public_refresh(kind, job.key, asdict(job), int(time.time() / 2))
        if request_identity is not None:
            raise ValueError('Workflow collection requires durable Kafka dispatch')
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

    async def perform_payload(self,payload):
        if payload.get('key', '').startswith('sample:'):
            from platforms.data_hub.application.watchlist_sampling import SLOT
            if time.time() - int(payload['key'].rsplit(':', 1)[1]) * SLOT > 60:
                return  # Don't drain outdated subscription jobs into a new burst.
        from platforms.data_hub.domain.timeframe import CanonicalTimeframe
        from platforms.data_hub.domain.market_query import Adjustment
        kind=payload['kind']
        if kind=='bars':
            values=payload['bars_query']
            query=BarQuery(**{**values,'timeframe':CanonicalTimeframe(values['timeframe']),
                'adjustment':Adjustment(values['adjustment']),'cache_policy':CachePolicy.REFRESH})
            result=await self._query_bars.execute(query,allow_refresh=True)
            if self._analytics is not None and result is not None:
                for offset in range(0,len(result.bars),1000):
                    bars=result.bars[offset:offset+1000]
                    await self._analytics.observe('bars',payload['key']+':'+str(offset),{'bars':[bar.to_dict() for bar in bars]})
        elif kind=='order-book':
            result=await self._query_order_book.collect(payload['provider_id'],payload['instrument_id'])
            if self._analytics is not None and result.snapshot_status == 'LIVE':
                await self._analytics.observe('book',payload['key'],result.to_dict())
        elif kind=='trade-tape':
            result=await self._query_trade_tape.collect(payload['provider_id'],payload['instrument_id'],payload['trade_tape_limit'])
            if self._analytics is not None and result.snapshot_status == 'LIVE' and result.trades:
                await self._analytics.observe('tape',payload['key'],result.to_dict())
        elif kind=='watchlist-quotes':
            quotes=await self._watchlist.collect_quotes()
            if self._analytics is not None and quotes:await self._analytics.observe('quotes',payload['key'],{'quotes':quotes})
        else:raise ValueError('Unsupported market dispatch kind')
