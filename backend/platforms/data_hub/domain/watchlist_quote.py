"""Provider-neutral display quote used by watchlists and market shortcuts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation


@dataclass(frozen=True, slots=True)
class WatchlistQuote:
    """A bounded display quote; never an execution-quality market-data claim."""

    instrument_id: str
    provider_id: str
    provider_symbol: str
    venue_id: str
    symbol: str
    display_name: str
    last: Decimal | None
    change: Decimal | None
    change_percent: Decimal | None
    volume: Decimal | None
    turnover: Decimal | None
    turnover_rate: Decimal | None
    previous_close: Decimal | None
    observed_at: datetime

    def to_dict(self) -> dict[str, str | None]:
        return {
            "instrument_id": self.instrument_id,
            "provider_id": self.provider_id,
            "provider_symbol": self.provider_symbol,
            "venue_id": self.venue_id,
            "symbol": self.symbol,
            "display_name": self.display_name,
            "last": _decimal_text(self.last),
            "change": _decimal_text(self.change),
            "change_percent": _decimal_text(self.change_percent),
            "volume": _decimal_text(self.volume),
            "turnover": _decimal_text(self.turnover),
            "turnover_rate": _decimal_text(self.turnover_rate),
            "previous_close": _decimal_text(self.previous_close),
            "observed_at": self.observed_at.isoformat(),
        }


def decimal_or_none(value: object) -> Decimal | None:
    try:
        text = str(value).strip()
        return Decimal(text) if text and text != "-" else None
    except (InvalidOperation, ValueError):
        return None


def percent_change(change: Decimal | None, previous_close: Decimal | None) -> Decimal | None:
    if change is None or previous_close in (None, Decimal("0")):
        return None
    return change / previous_close * Decimal("100")


def _decimal_text(value: Decimal | None) -> str | None:
    return format(value, "f") if value is not None else None
