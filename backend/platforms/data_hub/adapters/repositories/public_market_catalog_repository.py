"""Volatile symbol mappings for the no-key public-web market providers."""

from __future__ import annotations

import re
import os
from datetime import datetime, timezone

from platforms.data_hub.domain.instrument import AssetClass, Instrument
from platforms.data_hub.domain.symbol_mapping import SymbolMapping
from platforms.data_hub.ports.instrument_catalog_repository import InstrumentCatalogRepository


_US_SYMBOL = re.compile(r"^[A-Z][A-Z0-9.-]{0,9}$")
_FUTURE_SYMBOL = re.compile(r"^[A-Z]{1,3}[0-9]{0,4}$")

_FX_PAIRS = {
    "EURUSD": ("欧元 / 美元", "EUR", "USD"),
    "GBPUSD": ("英镑 / 美元", "GBP", "USD"),
    "USDJPY": ("美元 / 日元", "USD", "JPY"),
    "USDCNY": ("美元 / 离岸人民币", "USD", "CNY"),
    "USDCHF": ("美元 / 瑞士法郎", "USD", "CHF"),
    "AUDUSD": ("澳元 / 美元", "AUD", "USD"),
}
_FUTURES = {
    "RB0": ("螺纹钢连续", "CN.SHF"),
    "AU0": ("黄金连续", "CN.SHF"),
    "AG0": ("白银连续", "CN.SHF"),
    "CU0": ("沪铜连续", "CN.SHF"),
    "AL0": ("沪铝连续", "CN.SHF"),
    "IF0": ("沪深 300 连续", "CN.CFFEX"),
    "IC0": ("中证 500 连续", "CN.CFFEX"),
    "IH0": ("上证 50 连续", "CN.CFFEX"),
    "SC0": ("原油连续", "CN.INE"),
    "TA0": ("PTA 连续", "CN.ZCE"),
    "MA0": ("甲醇连续", "CN.ZCE"),
}
_US_NAMES = {
    "AAPL": "Apple Inc.", "MSFT": "Microsoft", "NVDA": "NVIDIA", "TSLA": "Tesla",
    "AMZN": "Amazon", "GOOGL": "Alphabet A", "META": "Meta Platforms", "AMD": "AMD",
    "NFLX": "Netflix", "BABA": "Alibaba ADR", "PLTR": "Palantir",
}
_US_TENCENT_EXCHANGE_SUFFIXES = {
    "AAPL": "OQ", "MSFT": "OQ", "NVDA": "OQ", "TSLA": "OQ", "AMZN": "OQ",
    "GOOGL": "OQ", "META": "OQ", "AMD": "OQ", "NFLX": "OQ", "BABA": "N",
    "PLTR": "N",
}


class PublicMarketCatalogRepository:
    """Decorates the durable catalog with reviewed, process-local public symbols.

    New public-web symbols are not persisted automatically.  A future reference
    data onboarding flow can promote the mapping to PostgreSQL without changing
    callers or the market-data contracts.
    """

    def __init__(self, primary: InstrumentCatalogRepository) -> None:
        self._primary = primary
        self._instruments: dict[str, Instrument] = {}
        self._mappings: dict[tuple[str, str], SymbolMapping] = {}

    async def search(self, query: str, provider_id: str, asset_class: AssetClass | None = None) -> list[Instrument]:
        if provider_id == "tencent_cn_public":
            return await self._primary.search(query, "eastmoney_public", asset_class)
        existing = await self._primary.search(query, provider_id, asset_class)
        if existing:
            return existing
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            instruments=self._public_matches(query,provider_id,asset_class)
            effective_from=datetime(2020,1,1,tzinfo=timezone.utc)
            for instrument in instruments:
                mapping=SymbolMapping(provider_id,self._provider_symbol(provider_id,instrument.symbol),instrument.instrument_id,
                                      'public-web-runtime-map-v1',effective_from)
                await self._primary.upsert_public_instrument_mapping(instrument,mapping)
            return instruments
        instruments = self._remember(self._public_matches(query, provider_id, asset_class), provider_id)
        await self._persist_for_local_watchlist(instruments, provider_id)
        return instruments

    async def get(self, instrument_id: str) -> Instrument | None:
        return self._instruments.get(instrument_id) or await self._primary.get(instrument_id)

    async def get_mapping(self, instrument_id: str, provider_id: str, as_of: datetime) -> SymbolMapping | None:
        if provider_id == "tencent_cn_public":
            base = await self._primary.get_mapping(instrument_id, "eastmoney_public", as_of)
            parts = instrument_id.split(":")
            if base is None or len(parts) != 3 or parts[0] != "EQUITY" or not re.fullmatch(r"\d{6}", parts[2]):
                return None
            prefix = {"CN.SSE": "sh", "CN.SZSE": "sz", "CN.BSE": "bj"}.get(parts[1])
            if not prefix:
                return None
            return SymbolMapping(provider_id, prefix + parts[2], instrument_id,
                                 "tencent-cn-v1", base.effective_from, base.effective_to)
        live = self._mappings.get((provider_id, instrument_id))
        if live is not None and live.is_effective_at(as_of):
            return live
        return await self._primary.get_mapping(instrument_id, provider_id, as_of)

    def _remember(self, instruments: list[Instrument], provider_id: str) -> list[Instrument]:
        effective_from = datetime(2020, 1, 1, tzinfo=timezone.utc)
        for instrument in instruments:
            self._instruments[instrument.instrument_id] = instrument
            provider_symbol = self._provider_symbol(provider_id, instrument.symbol)
            self._mappings[(provider_id, instrument.instrument_id)] = SymbolMapping(
                provider_id=provider_id,
                provider_symbol=provider_symbol,
                instrument_id=instrument.instrument_id,
                mapping_version="public-web-runtime-map-v1",
                effective_from=effective_from,
            )
        return instruments

    async def _persist_for_local_watchlist(
        self,
        instruments: list[Instrument],
        provider_id: str,
    ) -> None:
        """Optionally make runtime public symbols referencable by PostgreSQL.

        The seeded catalog intentionally has no persistence hook.  The
        PostgreSQL catalog provides one so ``local_watchlist_items`` can retain
        its foreign-key invariant for every enabled public provider.
        """
        upsert = getattr(self._primary, "upsert_public_instrument_mapping", None)
        if not callable(upsert):
            return
        for instrument in instruments:
            mapping = self._mappings[(provider_id, instrument.instrument_id)]
            await upsert(instrument, mapping)

    @staticmethod
    def _public_matches(query: str, provider_id: str, asset_class: AssetClass | None) -> list[Instrument]:
        normalized = query.upper().replace("/", "").replace("=", "").strip()
        if provider_id == "tencent_us_public" and asset_class in (None, AssetClass.EQUITY):
            matches = [symbol for symbol, name in _US_NAMES.items() if normalized in symbol or normalized in name.upper()]
            if not matches and _US_SYMBOL.fullmatch(normalized):
                matches = [normalized]
            return [
                Instrument(Instrument.build_id(AssetClass.EQUITY, "US.NASDAQ", symbol), AssetClass.EQUITY, "US.NASDAQ", symbol, _US_NAMES.get(symbol, f"{symbol} (US)"), "USD", "SHARE")
                for symbol in matches[:30]
            ]
        if provider_id == "sina_public" and asset_class is AssetClass.FX_SPOT:
            matches = [symbol for symbol, (name, _, _) in _FX_PAIRS.items() if normalized in symbol or normalized in name.upper()]
            return [
                Instrument(Instrument.build_id(AssetClass.FX_SPOT, "OTC.FX", symbol), AssetClass.FX_SPOT, "OTC.FX", symbol, values[0], values[2], "LOT")
                for symbol, values in ((symbol, _FX_PAIRS[symbol]) for symbol in matches[:30])
            ]
        if provider_id == "sina_public" and asset_class is AssetClass.FUTURE:
            matches = [symbol for symbol, (name, _) in _FUTURES.items() if normalized in symbol or normalized in name.upper()]
            if not matches and _FUTURE_SYMBOL.fullmatch(normalized):
                matches = [normalized]
            return [
                Instrument(Instrument.build_id(AssetClass.FUTURE, _FUTURES.get(symbol, ("", "CN.FUTURES"))[1], symbol), AssetClass.FUTURE, _FUTURES.get(symbol, ("", "CN.FUTURES"))[1], symbol, _FUTURES.get(symbol, (f"{symbol} 连续", "CN.FUTURES"))[0], "CNY", "CONTRACT")
                for symbol in matches[:30]
            ]
        if provider_id == "sina_public" and asset_class is None:
            return PublicMarketCatalogRepository._public_matches(query, provider_id, AssetClass.FX_SPOT) + PublicMarketCatalogRepository._public_matches(query, provider_id, AssetClass.FUTURE)
        return []

    @staticmethod
    def _provider_symbol(provider_id: str, symbol: str) -> str:
        if provider_id == "tencent_us_public":
            # Tencent's historical endpoint requires the exchange suffix; the
            # quote endpoint accepts a bare ticker, but using it for K-lines
            # returns a sparse oldest/latest fallback series.
            return f"us{symbol}.{_US_TENCENT_EXCHANGE_SUFFIXES.get(symbol, 'OQ')}"
        if provider_id == "sina_public" and symbol in _FX_PAIRS:
            return f"fx_s{symbol.lower()}"
        return symbol
