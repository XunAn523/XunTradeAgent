from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from typing import Any

from platforms.data_hub.domain.canonical_market_bar import BarSource, CanonicalMarketBar
from platforms.data_hub.domain.canonical_order_book import (
    OrderBookLevel,
    OrderBookSnapshot,
    OrderBookSnapshotStatus,
)
from platforms.data_hub.domain.canonical_trade_tape import (
    TradePrint,
    TradeSide,
    TradeTapeSnapshot,
    TradeTapeSnapshotStatus,
)
from platforms.data_hub.domain.quality import QualityStatus
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.market_cache import CachedBars, CachedOrderBook, CachedTradeTape


class RedisMarketCache:
    """JSON Redis cache that never serializes Python objects or financial floats."""

    def __init__(self, client: Any) -> None:
        self._client = client

    @property
    def client(self) -> Any:
        """Shared Redis client for cache-adjacent coordination adapters."""
        return self._client

    @classmethod
    def from_url(cls, url: str) -> "RedisMarketCache":
        try:
            from redis.asyncio import Redis
        except ImportError as exc:  # pragma: no cover - depends on deployment extra
            raise RuntimeError("Install the redis dependency to use MARKET_CACHE_BACKEND=redis") from exc
        return cls(Redis.from_url(url, decode_responses=True))

    async def get_bars(self, key: str) -> CachedBars | None:
        payload = await self._client.get(key)
        if payload is None:
            return None
        data = json.loads(payload)
        return CachedBars(
            bars=tuple(self._bar_from_dict(item) for item in data["bars"]),
            fetched_at=datetime.fromisoformat(data["fetched_at"]),
            observed_at=datetime.fromisoformat(data["observed_at"]),
            provider_latency_ms=int(data["provider_latency_ms"]),
            created_at=datetime.fromisoformat(data["created_at"]),
            history_complete=bool(data.get("history_complete", False)),
        )

    async def set_bars(self, key: str, value: CachedBars, ttl_seconds: int) -> None:
        payload = {
            "bars": [bar.to_dict() for bar in value.bars],
            "fetched_at": value.fetched_at.isoformat(),
            "observed_at": value.observed_at.isoformat(),
            "provider_latency_ms": value.provider_latency_ms,
            "created_at": value.created_at.isoformat(),
            "history_complete": value.history_complete,
        }
        await self._client.set(key, json.dumps(payload, separators=(",", ":")), ex=ttl_seconds)

    async def get_order_book(self, key: str) -> CachedOrderBook | None:
        payload = await self._client.get(key)
        if payload is None:
            return None
        data = json.loads(payload)
        return CachedOrderBook(
            snapshot=self._order_book_from_dict(data["snapshot"]),
            created_at=datetime.fromisoformat(data["created_at"]),
        )

    async def set_order_book(
        self, key: str, value: CachedOrderBook, ttl_seconds: int
    ) -> None:
        payload = {
            "snapshot": value.snapshot.to_dict(),
            "created_at": value.created_at.isoformat(),
        }
        await self._client.set(key, json.dumps(payload, separators=(",", ":")), ex=ttl_seconds)

    async def get_trade_tape(self, key: str) -> CachedTradeTape | None:
        payload = await self._client.get(key)
        if payload is None:
            return None
        data = json.loads(payload)
        return CachedTradeTape(
            snapshot=self._trade_tape_from_dict(data["snapshot"]),
            created_at=datetime.fromisoformat(data["created_at"]),
        )

    async def set_trade_tape(
        self, key: str, value: CachedTradeTape, ttl_seconds: int
    ) -> None:
        payload = {
            "snapshot": value.snapshot.to_dict(),
            "created_at": value.created_at.isoformat(),
        }
        await self._client.set(key, json.dumps(payload, separators=(",", ":")), ex=ttl_seconds)

    async def set_raw(self, key: str, value: str, ttl_seconds: int) -> None:
        await self._client.set(key, value, ex=ttl_seconds)

    async def close(self) -> None:
        await self._client.aclose()

    @staticmethod
    def _bar_from_dict(data: dict[str, object]) -> CanonicalMarketBar:
        source = data["source"]
        if not isinstance(source, dict):
            raise ValueError("cached market bar source is invalid")
        return CanonicalMarketBar(
            instrument_id=str(data["instrument_id"]),
            timeframe=CanonicalTimeframe(str(data["timeframe"])),
            open_time=datetime.fromisoformat(str(data["open_time"])),
            close_time=datetime.fromisoformat(str(data["close_time"])),
            open=Decimal(str(data["open"])),
            high=Decimal(str(data["high"])),
            low=Decimal(str(data["low"])),
            close=Decimal(str(data["close"])),
            volume=Decimal(str(data["volume"])) if data.get("volume") is not None else None,
            turnover=Decimal(str(data["turnover"])) if data.get("turnover") is not None else None,
            price_currency=str(data["price_currency"]),
            price_basis=str(data["price_basis"]),
            volume_unit=str(data["volume_unit"]),
            is_closed=bool(data["is_closed"]),
            source=BarSource(
                provider_id=str(source["provider_id"]),
                provider_schema_version=str(source["provider_schema_version"]),
                mapping_version=str(source["mapping_version"]),
                transformer_version=str(source["transformer_version"]),
            ),
            revision=int(data["revision"]),
            quality_status=QualityStatus(str(data["quality_status"])),
            derived_from_timeframe=(
                CanonicalTimeframe(str(data["derived_from_timeframe"]))
                if data.get("derived_from_timeframe")
                else None
            ),
        )

    @staticmethod
    def _order_book_from_dict(data: dict[str, object]) -> OrderBookSnapshot:
        def levels(value: object) -> tuple[OrderBookLevel, ...]:
            if not isinstance(value, list):
                raise ValueError("cached order-book levels are invalid")
            return tuple(
                OrderBookLevel(
                    level=int(item["level"]),
                    price=Decimal(str(item["price"])),
                    quantity=(
                        Decimal(str(item["quantity"]))
                        if item.get("quantity") is not None
                        else None
                    ),
                )
                for item in value
                if isinstance(item, dict)
            )

        return OrderBookSnapshot(
            instrument_id=str(data["instrument_id"]),
            provider_id=str(data["provider_id"]),
            provider_schema_version=str(data["provider_schema_version"]),
            bids=levels(data["bids"]),
            asks=levels(data["asks"]),
            fetched_at=datetime.fromisoformat(str(data["fetched_at"])),
            observed_at=datetime.fromisoformat(str(data["observed_at"])),
            provider_latency_ms=int(data["provider_latency_ms"]),
            snapshot_status=OrderBookSnapshotStatus(str(data["snapshot_status"])),
            last_price=(
                Decimal(str(data["last_price"]))
                if data.get("last_price") is not None
                else None
            ),
        )

    @staticmethod
    def _trade_tape_from_dict(data: dict[str, object]) -> TradeTapeSnapshot:
        rows = data.get("trades")
        if not isinstance(rows, list):
            raise ValueError("cached trade-tape rows are invalid")
        trades = tuple(
            TradePrint(
                sequence=int(item["sequence"]),
                observed_at=datetime.fromisoformat(str(item["observed_at"])),
                price=Decimal(str(item["price"])),
                quantity=(
                    Decimal(str(item["quantity"]))
                    if item.get("quantity") is not None
                    else None
                ),
                side=TradeSide(str(item["side"])),
            )
            for item in rows
            if isinstance(item, dict)
        )
        return TradeTapeSnapshot(
            instrument_id=str(data["instrument_id"]),
            provider_id=str(data["provider_id"]),
            provider_schema_version=str(data["provider_schema_version"]),
            trades=trades,
            fetched_at=datetime.fromisoformat(str(data["fetched_at"])),
            observed_at=datetime.fromisoformat(str(data["observed_at"])),
            provider_latency_ms=int(data["provider_latency_ms"]),
            snapshot_status=TradeTapeSnapshotStatus(str(data["snapshot_status"])),
        )
