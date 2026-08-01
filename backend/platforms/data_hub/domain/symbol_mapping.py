from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class SymbolMapping:
    provider_id: str
    provider_symbol: str
    instrument_id: str
    mapping_version: str
    effective_from: datetime
    effective_to: datetime | None = None
    provider_contract: str | None = None

    def is_effective_at(self, value: datetime) -> bool:
        return value >= self.effective_from and (self.effective_to is None or value < self.effective_to)
