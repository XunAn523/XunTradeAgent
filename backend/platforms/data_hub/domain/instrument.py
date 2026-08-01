from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class AssetClass(StrEnum):
    EQUITY = "EQUITY"
    FUTURE = "FUTURE"
    CRYPTO = "CRYPTO"
    FX_SPOT = "FX_SPOT"


@dataclass(frozen=True, slots=True)
class Instrument:
    instrument_id: str
    asset_class: AssetClass
    venue_id: str
    symbol: str
    display_name: str
    quote_currency: str
    volume_unit: str

    @staticmethod
    def build_id(asset_class: AssetClass, venue_id: str, symbol: str, contract_id: str | None = None) -> str:
        parts = [asset_class.value, venue_id, symbol]
        if contract_id:
            parts.append(contract_id)
        return ":".join(parts)
