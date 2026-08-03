"""Canonical categories for provider payloads and converter registrations."""

from __future__ import annotations

from enum import StrEnum


class MarketDataKind(StrEnum):
    """A provider capability is declared per independently convertible payload kind.

    The A-share MVP implements ``BAR`` only. The other kinds deliberately stay
    unimplemented until a reviewed Provider is introduced, so an MT5, futures,
    US-equity, or crypto adapter can add a converter without changing the
    market-bar contract.
    """

    BAR = "BAR"
    QUOTE = "QUOTE"
    TICK = "TICK"
    ORDER_BOOK = "ORDER_BOOK"
    CORPORATE_ACTION = "CORPORATE_ACTION"
    FUNDAMENTAL = "FUNDAMENTAL"
    TRADING_SPEC = "TRADING_SPEC"
