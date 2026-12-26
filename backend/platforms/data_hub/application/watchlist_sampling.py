"""Paced public subscriptions. Never run a crawler in the API process."""
import asyncio
import logging
from datetime import datetime, timedelta, timezone

from platforms.data_hub.application.watchlist_calendar import CN, sampling_window

logger = logging.getLogger(__name__)
SLOT = 5


def session_open(instrument: str, now: datetime, china_day: bool | None) -> bool:
    """Compatibility predicate for display-only subscriptions."""
    return sampling_window(instrument, now, china_day).active


async def _registered_day(pool, day):
    # Archived versions are retained. Conflicting active versions cannot
    # override a closure, and no rows means consult the bundled reference.
    return await pool.fetchval("""
        select bool_and(s.is_trading_day) from market.market_calendar_sessions s
        join market.market_calendars c on c.calendar_id=s.calendar_id and c.version=s.calendar_version
        where s.calendar_id='CN.SSE_EQUITY_DAILY' and s.trading_date=$1
          and (c.effective_from at time zone 'Asia/Shanghai')::date <= $1
          and (c.effective_to is null or (c.effective_to at time zone 'Asia/Shanghai')::date > $1)
    """, day)


async def schedule_slot(collector, now: datetime):
    items = await collector._watchlist.subscriptions()
    is_day = previous = None
    if any(item.instrument_id.startswith(("EQUITY:CN.", "FUTURE:CN.")) for item in items):
        pool = await collector._dispatch.pool()
        local = now.astimezone(CN)
        is_day = await _registered_day(pool, local.date())
        if local.hour * 100 + local.minute < 230 and any(i.instrument_id.startswith("FUTURE:CN.") for i in items):
            previous = await _registered_day(pool, local.date() - timedelta(days=1))
    active = sorted((item.instrument_id, item.provider_id) for item in items
                    if sampling_window(item.instrument_id, now, is_day, previous_china_day=previous).active)
    slot = int(now.timestamp()) // SLOT
    # No more than one target every five seconds and once per 30 s per symbol.
    index = slot % max(6, len(active))
    if index >= len(active):
        return
    instrument, provider = active[index]
    if instrument.startswith("EQUITY:CN."):
        provider = "tencent_cn_public"
    await collector.sample(provider, instrument, slot, tape=instrument.startswith(("EQUITY:CN.SSE:", "EQUITY:CN.SZSE:")))


async def follow_watchlist(collector):
    while True:
        try:
            await schedule_slot(collector, datetime.now(timezone.utc))
        except Exception as exc:
            logger.warning("Public watchlist scheduling deferred (%s)", type(exc).__name__)
        await asyncio.sleep(SLOT - datetime.now(timezone.utc).timestamp() % SLOT)
