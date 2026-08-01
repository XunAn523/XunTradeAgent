from __future__ import annotations

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar
from platforms.shared.kernel.errors import InvalidMarketDataError


def validate_bar(bar: CanonicalMarketBar) -> CanonicalMarketBar:
    if bar.open_time >= bar.close_time:
        raise InvalidMarketDataError("bar open_time must be before close_time")
    if bar.high < max(bar.open, bar.close) or bar.low > min(bar.open, bar.close) or bar.high < bar.low:
        raise InvalidMarketDataError("bar OHLC values are inconsistent")
    if bar.volume is not None and bar.volume < 0:
        raise InvalidMarketDataError("bar volume cannot be negative")
    if bar.turnover is not None and bar.turnover < 0:
        raise InvalidMarketDataError("bar turnover cannot be negative")
    if bar.open_time.tzinfo is None or bar.close_time.tzinfo is None:
        raise InvalidMarketDataError("bar timestamps must be timezone aware")
    return bar
