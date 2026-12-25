from __future__ import annotations

import asyncio
import hashlib
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from urllib.parse import urlsplit

from platforms.data_hub.domain.canonical_market_bar import BarSource, CanonicalMarketBar
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.quality import QualityStatus
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.shared.kernel.ids import new_uuid7


_LOCAL_TENANT_ID = "00000000-0000-0000-0000-000000000001"


class ClickHouseMarketFactStore:
    """ClickHouse projection for append-only revisions and historical reads."""

    def __init__(self,url: str,username: str,password: str,*,connect_timeout=10,read_timeout=300,query_retries=2) -> None:
        self._url = url
        self._username = username
        self._password = password
        self._connect_timeout,self._read_timeout,self._query_retries=connect_timeout,read_timeout,query_retries
        self._client: Any | None = None
        self._lock = asyncio.Lock()

    async def append_bar_revisions(
        self, *, asset_class: AssetClass, bars: tuple[CanonicalMarketBar, ...]
    ) -> None:
        if not bars:
            return
        inserted_at = datetime.now(timezone.utc)
        rows = [
            [
                new_uuid7(),
                1,
                _LOCAL_TENANT_ID,
                bar.source.provider_id,
                bar.source.provider_schema_version,
                bar.source.mapping_version,
                bar.source.transformer_version,
                bar.instrument_id,
                asset_class.value,
                bar.timeframe.value,
                bar.open_time,
                bar.close_time,
                bar.revision,
                bar.open,
                bar.high,
                bar.low,
                bar.close,
                bar.volume,
                bar.turnover,
                bar.price_currency,
                bar.price_basis,
                bar.volume_unit,
                int(bar.is_closed),
                bar.quality_status.value,
                self._bar_hash(bar),
                inserted_at,
            ]
            for bar in bars
        ]
        columns = [
            "event_id", "schema_version", "tenant_id", "provider_id", "provider_schema_version",
            "mapping_version", "transformer_version", "instrument_id", "asset_class", "timeframe",
            "open_time", "close_time", "revision", "open", "high", "low", "close", "volume",
            "turnover", "price_currency", "price_basis", "volume_unit", "is_closed",
            "quality_status", "source_hash", "ingested_at",
        ]
        client = await self._get_client()
        await asyncio.to_thread(client.insert, "market_data.canonical_bar_revisions_v1", rows, column_names=columns)

    async def latest_closed_bars(
        self, *, provider_id: str, instrument_id: str, timeframe: str, limit: int
    ) -> tuple[CanonicalMarketBar, ...]:
        read = await self.read_closed_bars(
            provider_id=provider_id, instrument_id=instrument_id, timeframe=timeframe, limit=limit
        )
        return read.bars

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
    ) -> HistoryRead:
        if not 1 <= limit <= 50_000:
            raise ValueError("limit must be between 1 and 50000")
        if not provider_id.strip():
            raise ValueError("provider_id is required for historical reads")
        if revision is not None and revision < 1:
            raise ValueError("revision must be positive")
        filters = [
            "tenant_id = {tenant_id:UUID}",
            "provider_id = {provider_id:String}",
            "instrument_id = {instrument_id:String}",
            "timeframe = {timeframe:String}",
            "is_closed = 1",
        ]
        parameters: dict[str, Any] = {
            "tenant_id": _LOCAL_TENANT_ID, "provider_id": provider_id,
            "instrument_id": instrument_id, "timeframe": timeframe, "limit": limit,
        }
        if revision is not None:
            filters.append("revision = {revision:UInt32}")
            parameters["revision"] = revision
        if start_at is not None:
            # Preserve query precision independently of the millisecond facts.
            # Ordinary datetime binding drops subseconds; the driver's _64 path
            # plus a microsecond parameter keeps exclusive seed+1us boundaries.
            filters.append("open_time >= {start_at:DateTime64(6)}")
            parameters["start_at_64"] = start_at
        if end_at is not None:
            filters.append("open_time <= {end_at:DateTime64(6)}")
            parameters["end_at_64"] = end_at
        where = " and ".join(filters)
        query = f"""
            select * from (
                select instrument_id, timeframe, open_time, close_time, revision,
                       provider_id, provider_schema_version, mapping_version, transformer_version,
                       open, high, low, close, volume, turnover, price_currency, price_basis,
                       volume_unit, quality_status
                  from (
                      select *, row_number() over (
                          partition by provider_id, instrument_id, timeframe, open_time
                          order by revision desc, ingested_at desc, event_id desc
                      ) as revision_rank
                      from market_data.canonical_bar_revisions_v1
                      where {where}
                  ) where revision_rank = 1
                 order by open_time desc
                 limit {{limit:UInt32}}
            ) order by open_time asc
        """
        client = await self._get_client()
        result = await asyncio.to_thread(client.query, query, parameters=parameters)
        names = result.column_names
        bars = tuple(self._bar_from_row(dict(zip(names, row))) for row in result.result_rows)
        watermarks = {bar.open_time.isoformat(): bar.revision for bar in bars}
        quality: dict[str, int] = {}
        for bar in bars:
            quality[bar.quality_status.value] = quality.get(bar.quality_status.value, 0) + 1
        return HistoryRead(bars=bars, high_watermark=watermarks, quality_summary=quality)

    async def close(self) -> None:
        client=self._client
        self._client = None
        if client is not None and callable(getattr(client,'close',None)):
            await asyncio.to_thread(client.close)

    async def read_ticks(self, provider: str, instrument: str, kind: str, limit: int,
                         day: str | None = None) -> list[dict]:
        """Read one source only, with a bounded result and precise decimal strings."""
        if not 1 <= limit <= 500 or kind not in ("trade", "quote"):
            raise ValueError("Invalid Tick window")
        if kind == "trade":
            table = "market_data.trade_prints_logical_v1"
            fields = "sequence, toString(price) AS px, toString(quantity) AS qty, side"
            order = "sequence DESC, source_hash"
        else:
            table = "market_data.quote_ticks_logical_v1"
            fields = ("toString(last_price) AS last, toString(bid_price) AS bid, toString(ask_price) AS ask, "
                      "toString(bid_size) AS bid_qty, toString(ask_size) AS ask_qty")
            order = "source_hash"
        params = {"tenant": _LOCAL_TENANT_ID, "instrument": instrument, "provider": provider, "limit": limit}
        where = """tenant_id={tenant:UUID} AND provider_id={provider:String}
                   AND instrument_id={instrument:String}"""
        if day:
            params["day"] = day
            where += " AND toDate(observed_at, 'Asia/Shanghai')={day:Date}"
        sql = f"""SELECT toUnixTimestamp64Milli(toDateTime64(observed_at, 3)) AS time_ms, {fields}
                  FROM {table} WHERE {where}
                  ORDER BY observed_at DESC, {order}
                  LIMIT 1 BY observed_at, source_hash LIMIT {{limit:UInt32}}"""
        client = await self._get_client()
        result = await asyncio.to_thread(client.query, sql, parameters=params, settings={"max_execution_time": 5})
        return [dict(zip(result.column_names, row)) for row in result.result_rows]

    async def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        async with self._lock:
            if self._client is None:
                import clickhouse_connect

                endpoint=urlsplit(self._url)
                if endpoint.scheme not in {'http','https'} or not endpoint.hostname or endpoint.username or endpoint.password:
                    raise ValueError('ClickHouse requires an HTTP(S) endpoint and separately configured credentials')
                self._client = await asyncio.to_thread(clickhouse_connect.get_client,
                    host=endpoint.hostname,secure=endpoint.scheme=='https',
                    port=endpoint.port or (443 if endpoint.scheme=='https' else 8123),proxy_path=endpoint.path,
                    username=self._username,
                    password=self._password,
                    connect_timeout=self._connect_timeout,send_receive_timeout=self._read_timeout,
                    query_retries=self._query_retries,autogenerate_session_id=False,
                )
        return self._client

    @staticmethod
    def _bar_hash(bar: CanonicalMarketBar) -> str:
        return hashlib.sha256(repr(bar.to_dict()).encode("utf-8")).hexdigest()

    @staticmethod
    def _bar_from_row(row: dict[str, Any]) -> CanonicalMarketBar:
        def text(value: Any) -> str:
            return value.decode("utf-8").rstrip("\x00") if isinstance(value, bytes) else str(value)

        def utc(value: datetime) -> datetime:
            return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)

        return CanonicalMarketBar(
            instrument_id=row["instrument_id"],
            timeframe=CanonicalTimeframe(row["timeframe"]),
            open_time=utc(row["open_time"]),
            close_time=utc(row["close_time"]),
            open=Decimal(str(row["open"])),
            high=Decimal(str(row["high"])),
            low=Decimal(str(row["low"])),
            close=Decimal(str(row["close"])),
            volume=Decimal(str(row["volume"])) if row["volume"] is not None else None,
            turnover=Decimal(str(row["turnover"])) if row["turnover"] is not None else None,
            price_currency=text(row["price_currency"]),
            price_basis=text(row["price_basis"]),
            volume_unit=text(row["volume_unit"]),
            is_closed=True,
            source=BarSource(
                provider_id=text(row["provider_id"]),
                provider_schema_version=text(row["provider_schema_version"]),
                mapping_version=text(row["mapping_version"]),
                transformer_version=text(row["transformer_version"]),
            ),
            revision=int(row["revision"]),
            quality_status=QualityStatus(text(row["quality_status"])),
        )
