"""Public quote sampling only. These windows confer no research or execution rights."""
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from functools import lru_cache
import json
import logging
from pathlib import Path
from zoneinfo import ZoneInfo


CN = ZoneInfo("Asia/Shanghai")
NY = ZoneInfo("America/New_York")
DATA = Path(__file__).resolve().parents[3] / "reference_data"
YEARS = (2025, 2026, 2027)
# Supported public catalogue products only. A guessed 23:00 close for unknown
# futures would silently subscribe day-only contracts to a night session.
_NIGHT_END = {
    ("CN.SHF", "AU"): 230, ("CN.SHF", "AG"): 230, ("CN.INE", "SC"): 230,
    ("CN.SHF", "CU"): 100, ("CN.SHF", "AL"): 100,
    ("CN.SHF", "RB"): 2300, ("CN.ZCE", "TA"): 2300, ("CN.ZCE", "MA"): 2300,
}
_FX_PAIRS = {"EURUSD", "GBPUSD", "USDJPY", "USDCNY", "USDCHF", "AUDUSD"}


@dataclass(frozen=True)
class SamplingWindow:
    active: bool
    basis: str
    approximate: bool = False
    purpose: str = "DISPLAY_ONLY"


def _read(name):
    return json.loads((DATA / name).read_text(encoding="utf-8"))


@lru_cache(maxsize=3)
def _sse_closures(year):
    filename = "sse-calendar-2025-2026.json" if year <= 2026 else f"sse-calendar-{year}.json"
    calendar = _read(filename)
    ranges = calendar["years"][str(year)]
    if (calendar["schema_version"] != "exchange-holidays.v1" or calendar["exchange"] != "CN.SSE"
            or calendar["timezone"] != CN.key or not ranges):
        raise ValueError("Bad SSE sampling reference")
    closed = set()
    for left, right in ranges:
        start, end = date.fromisoformat(left), date.fromisoformat(right)
        if start.year != year or end.year != year or not 0 <= (end-start).days < 16:
            raise ValueError("Bad SSE closure interval")
        closed.update(start + timedelta(days=i) for i in range((end-start).days + 1))
    return frozenset(closed)


@lru_cache(maxsize=1)
def _sessions():
    data = _read("watchlist-sessions-2025-2027.json")
    if (data["schema_version"] != "watchlist-sessions.v1" or data["purpose"] != "DISPLAY_ONLY"
            or data["us_cash"]["timezone"] != NY.key):
        raise ValueError("Bad watchlist calendar")
    for year in YEARS:
        days = data["us_cash"]["years"][str(year)]
        closed = {date.fromisoformat(f"{year}-{s}") for s in days["closed"]}
        shortened = {date.fromisoformat(f"{year}-{s}") for s in days["close_at_1300"]}
        if not closed or not shortened or closed & shortened or any(d.weekday() >= 5 for d in closed | shortened):
            raise ValueError("Bad US trading calendar")
    return data


def _china_day(day, registered):
    # PG can veto a sampling day, but an obsolete or incomplete version cannot
    # enable a weekend or override the reviewed holiday reference.
    return (day.year in YEARS and day.weekday() < 5 and registered is not False
            and day not in _sse_closures(day.year))


def _futures(venue, symbol, day, hm, china_day, previous_china_day):
    product = symbol.rstrip("0123456789")
    if venue == "CN.CFFEX" and product in {"IF", "IC", "IH"}:
        return _china_day(day, china_day) and (930 <= hm < 1130 or 1300 <= hm < 1500)
    end = _NIGHT_END.get((venue, product))
    if end is None:
        return False
    if 900 <= hm < 1015 or 1030 <= hm < 1130 or 1330 <= hm < 1500:
        return _china_day(day, china_day)
    overnight = end < 900 and hm < end
    if not overnight and not (2100 <= hm < (2400 if end < 900 else end)):
        return False
    # Saturday 01:00 can belong to Friday's evening window. Monday 01:00
    # never does. Night sessions stop before a holiday, including across years.
    start = day - timedelta(days=1) if overnight else day
    if not _china_day(start, previous_china_day if overnight else china_day):
        return False
    following = start + timedelta(days=3 if start.weekday() == 4 else 1)
    return (start.isoformat() not in _sessions()["cn_futures"]["no_night_starts"]
            and _china_day(following, china_day if day == following else None))


def sampling_window(instrument: str, now: datetime, china_day: bool | None = None, *,
                    previous_china_day: bool | None = None) -> SamplingWindow:
    """A venue-specific display window with explicit approximation and missing-data states."""
    if now.utcoffset() is None:
        raise ValueError("A timezone-aware sampling timestamp is required")
    parts = instrument.split(":")
    if len(parts) != 3 or not parts[2]:
        return SamplingWindow(False, "UNSUPPORTED")
    asset, venue, symbol = parts
    local = now.astimezone(NY if venue.startswith("US.") or asset == "FX_SPOT" else CN)
    day, hm = local.date(), local.hour * 100 + local.minute
    if day.year not in YEARS:
        return SamplingWindow(False, "OUTSIDE_REVIEWED_YEARS")
    try:
        if asset == "EQUITY" and venue in {"CN.SSE", "CN.SZSE", "CN.BSE"}:
            active = _china_day(day, china_day) and (930 <= hm < 1130 or 1300 <= hm < 1500)
            return SamplingWindow(active, "CN_SSE_REFERENCE", venue != "CN.SSE")
        if asset == "EQUITY" and venue in {"US.NASDAQ", "US.NYSE"}:
            schedule = _sessions()["us_cash"]["years"][str(day.year)]
            key = day.isoformat()[5:]
            end = 1300 if key in schedule["close_at_1300"] else 1600
            active = day.weekday() < 5 and key not in schedule["closed"] and 930 <= hm < end
            return SamplingWindow(active, "US_CASH_EARLY_CLOSE" if end == 1300 else "US_CASH_REGULAR")
        if asset == "FX_SPOT" and venue == "OTC.FX" and symbol in _FX_PAIRS:
            rules = _sessions()["fx_week"]
            key, wd = day.isoformat()[5:], day.weekday()
            active = ((wd < 4 or wd == 4 and hm < 1700 or wd == 6 and hm >= 1700)
                      and key not in rules["closed"] and not (key in rules["pause_after_1700"] and hm >= 1700))
            return SamplingWindow(active, "FX_INDICATIVE_WEEK", True)
        if asset == "FUTURE" and venue.startswith("CN."):
            active = _futures(venue, symbol, day, hm, china_day, previous_china_day)
            return SamplingWindow(active, "CN_FUTURES_INDICATIVE", True)
    except (OSError, KeyError, TypeError, ValueError):
        logging.getLogger(__name__).warning("Watchlist reference unavailable for %s in %d", venue, day.year)
        return SamplingWindow(False, "REFERENCE_UNAVAILABLE")
    return SamplingWindow(False, "UNSUPPORTED")
