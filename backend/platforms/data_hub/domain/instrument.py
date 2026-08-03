from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class AssetClass(StrEnum):
    EQUITY = "EQUITY"
    FUND = "FUND"
    INDEX = "INDEX"
    BOND = "BOND"
    FUTURE = "FUTURE"
    OPTION = "OPTION"
    CRYPTO = "CRYPTO"
    FX_SPOT = "FX_SPOT"
    FX_FORWARD = "FX_FORWARD"
    CFD = "CFD"
    COMMODITY = "COMMODITY"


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
