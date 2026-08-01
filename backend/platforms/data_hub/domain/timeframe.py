from __future__ import annotations

from enum import StrEnum


class CanonicalTimeframe(StrEnum):
    M1 = "1m"
    M5 = "5m"
    M15 = "15m"
    M30 = "30m"
    H1 = "1h"
    H4 = "4h"
    D1 = "1d"
    MONTH1 = "1month"


INTRADAY_TIMEFRAMES = {
    CanonicalTimeframe.M1,
    CanonicalTimeframe.M5,
    CanonicalTimeframe.M15,
    CanonicalTimeframe.M30,
    CanonicalTimeframe.H1,
}
