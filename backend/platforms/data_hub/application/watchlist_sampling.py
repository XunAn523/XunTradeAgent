"""Paced public subscriptions. Never run a crawler in the API process."""
import asyncio
import logging
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)
CN = ZoneInfo("Asia/Shanghai")
NY = ZoneInfo("America/New_York")
SLOT = 5


def session_open(instrument: str, now: datetime, china_day: bool | None) -> bool:
    """Display windows only. Do not reuse this approximation for order eligibility."""
    local = now.astimezone(NY if instrument.startswith(("EQUITY:US.", "FX_SPOT:")) else CN)
    day = local.weekday()
    hm = local.hour * 100 + local.minute
    if instrument.startswith("FX_SPOT:"):
        return (day < 4 or day == 4 and hm < 1700 or day == 6 and hm >= 1700)
    if instrument.startswith("EQUITY:US."):
        return day < 5 and (local.month, local.day) not in {(1, 1), (12, 25)} and 930 <= hm < 1600
    weekday = day < 5 and china_day is not False
    if instrument.startswith("EQUITY:CN.") or instrument.startswith("FUTURE:CN.CFFEX:"):
        return weekday and (930 <= hm < 1130 or 1300 <= hm < 1500)
    if not instrument.startswith("FUTURE:CN."):
        return False
    if weekday and (900 <= hm < 1015 or 1030 <= hm < 1130 or 1330 <= hm < 1500):
        return True
    symbol = instrument.split(":")[-1].rstrip("0123456789")
    end = {"AU": 230, "AG": 230, "SC": 230, "CU": 100, "AL": 100}.get(symbol, 0)
    if hm < end:
        return 1 <= day <= 5 and (day == 5 or china_day is not False)
    return weekday and 2100 <= hm < (2400 if end else 2300)


async def schedule_slot(collector, now: datetime):
    pool = await collector._dispatch.pool()
    is_day = await pool.fetchval("""select bool_or(is_trading_day) from market.market_calendar_sessions
        where calendar_id='CN.SSE_EQUITY_DAILY' and trading_date=$1""", now.astimezone(CN).date())
    items = await collector._watchlist.subscriptions()
    active = sorted((item.instrument_id, item.provider_id) for item in items
                    if session_open(item.instrument_id, now, is_day))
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
