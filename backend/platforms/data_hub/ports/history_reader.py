from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar


@dataclass(frozen=True, slots=True)
class HistoryRead:
    bars: tuple[CanonicalMarketBar, ...]
    high_watermark: dict[str, int]
    quality_summary: dict[str, int]
    read_authority: str = "CANONICAL_FACTS"


class CanonicalHistoryReader(Protocol):
    async def read_closed_bars(
        self,
        *,
        provider_id: str,
        instrument_id: str,
        timeframe: str,
        limit: int,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        revision: int | None = None,
    ) -> HistoryRead: ...
