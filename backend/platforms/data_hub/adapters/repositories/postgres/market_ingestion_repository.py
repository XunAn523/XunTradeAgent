"""PostgreSQL ingestion batch and transactional-outbox writer."""

from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar
from platforms.data_hub.domain.instrument import AssetClass
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID, PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.kernel.errors import UnknownInstrumentMappingError
from platforms.shared.kernel.market_stream import market_stream_key


class PostgresMarketIngestionRepository:
    """Durable producer for ``market.raw.normalized.v1``.

    A batch is content-addressed from canonical rows.  Repeating the same
    provider page therefore returns its prior batch without creating more
    Kafka work; changed content receives a new batch and per-bar dedup keys.
    """

    def __init__(self, database_url: str) -> None:
        self._database_url = database_url
        self._outbox = PostgresOutboxRepository(database_url)
        self._pool: Any | None = None
        self._guard = asyncio.Lock()

    async def record_bars(
        self,
        *,
        asset_class: AssetClass,
        bars: tuple[CanonicalMarketBar, ...],
    ) -> str | None:
        if not bars:
            return None
        provider_id = bars[0].source.provider_id
        if any(bar.source.provider_id != provider_id for bar in bars):
            raise ValueError("a normalized ingestion batch must contain one provider")
        bars=tuple(sorted(bars,key=lambda bar:(bar.instrument_id,bar.timeframe.value,bar.open_time,bar.revision)))
        external_batch_key = self._batch_key(asset_class, bars)
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                # Existing runtime catalogs may predate canonical-schema registration.
                # Promote only a reviewed compatibility row, never synthesize reference data.
                for instrument_id in sorted({bar.instrument_id for bar in bars}):
                    await connection.execute('''insert into market.instruments(instrument_id,asset_class,venue_id,symbol,display_name,quote_currency,volume_unit)
                        select instrument_id,asset_class,venue_id,symbol,display_name,quote_currency,volume_unit from public.instruments
                        where instrument_id=$1 on conflict do nothing''',instrument_id)
                    if not await connection.fetchval('select exists(select 1 from market.instruments where instrument_id=$1)',instrument_id):
                        raise UnknownInstrumentMappingError('Canonical ingestion requires a registered instrument')
                # A batch can touch several series. Acquire all stream locks in
                # one order before triggers take their per-record locks.
                streams={market_stream_key(LOCAL_TENANT_ID,'market.raw.normalized.v1',{'bar':bar.to_dict()}) for bar in bars}
                for stream in sorted(streams):
                    await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','outbox-stream:market.raw.normalized.v1:'+stream)
                existing = await connection.fetchval(
                    """
                    select batch_id::text
                      from market.ingestion_batches
                     where provider_id = $1 and external_batch_key = $2
                    """,
                    provider_id,
                    external_batch_key,
                )
                if existing is not None:
                    linked=await connection.fetchval('select count(*) from market.ingestion_batch_events where batch_id=$1::uuid',existing)
                    if linked==len(bars):return str(existing)

                batch_id = str(existing) if existing else new_uuid7()
                now = datetime.now(timezone.utc)
                if existing is None:await connection.execute(
                    """
                    insert into market.ingestion_batches (
                        batch_id, provider_id, external_batch_key, state, schema_version,
                        record_count, started_at, completed_at
                    ) values ($1::uuid, $2, $3, 'RUNNING', 'canonical-bar-v1', $4, $5, $5)
                    """,
                    batch_id,
                    provider_id,
                    external_batch_key,
                    len(bars),
                    now,
                )
                for ordinal,bar in enumerate(bars):
                    bar_hash = self._bar_hash(bar)
                    payload = {
                        "ingestion_batch_id": batch_id,
                        "asset_class": asset_class.value,
                        "bar": bar.to_dict(),
                    }
                    dedup_key = ":".join(
                        (
                            provider_id,
                            bar.instrument_id,
                            bar.timeframe.value,
                            bar.open_time.isoformat(),
                            str(bar.revision),
                            bar_hash,
                        )
                    )
                    await self._outbox.append(
                        EventEnvelope.create(
                            "market.raw.normalized.v1",
                            payload,
                            dedup_key=dedup_key,
                            tenant_id=LOCAL_TENANT_ID,
                        ),
                        aggregate_type="market_bar",
                        aggregate_id=f"{bar.instrument_id}:{bar.timeframe.value}",
                        connection=connection,
                    )
                    stored=await connection.fetchrow('''select event_id,payload from core.outbox_events where tenant_id=$1::uuid
                        and aggregate_type='market_bar' and aggregate_id=$2 and event_type='market.raw.normalized.v1' and dedup_key=$3''',
                        LOCAL_TENANT_ID,f'{bar.instrument_id}:{bar.timeframe.value}',dedup_key)
                    original=stored['payload'] if isinstance(stored['payload'],dict) else json.loads(stored['payload'])
                    checksum=hashlib.sha256(json.dumps(original['bar'],ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
                    if checksum!=bar_hash or original['asset_class']!=asset_class.value:raise ValueError('DURABLE_SOURCE_EVENT_CONTENT_DIFFERS')
                    await connection.execute('''insert into market.ingestion_batch_events(batch_id,ordinal,event_id,bar_hash)
                        values($1::uuid,$2,$3,$4) on conflict do nothing''',batch_id,ordinal,stored['event_id'],bar_hash)
                    await connection.execute(
                        """
                        insert into market.ingestion_watermarks (
                            provider_id, instrument_id, timeframe, last_open_time,
                            last_revision, last_event_id, updated_at
                        ) values ($1, $2, $3, $4, $5, null, now())
                        on conflict (provider_id, instrument_id, timeframe) do update set
                            last_open_time = greatest(
                                market.ingestion_watermarks.last_open_time,
                                excluded.last_open_time
                            ),
                            last_revision = greatest(
                                coalesce(market.ingestion_watermarks.last_revision, 0),
                                excluded.last_revision
                            ),
                            updated_at = now()
                        """,
                        provider_id,
                        bar.instrument_id,
                        bar.timeframe.value,
                        bar.open_time,
                        bar.revision,
                    )
                if existing is None:await connection.execute(
                    """
                    insert into market.data_quality_reports (
                        report_id, batch_id, instrument_id, timeframe, quality_status
                    ) values ($1::uuid, $2::uuid, $3, $4, $5)
                    """,
                    new_uuid7(),
                    batch_id,
                    bars[-1].instrument_id,
                    bars[-1].timeframe.value,
                    self._quality_status(bars),
                )
                if existing is None:await connection.execute(
                    "update market.ingestion_batches set state = 'SUCCEEDED' where batch_id = $1::uuid",
                    batch_id,
                )
                return batch_id

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
        await self._outbox.close()

    async def find_recorded_batch(self,*,asset_class,bars):
        if not bars:return None
        ordered=tuple(sorted(bars,key=lambda bar:(bar.instrument_id,bar.timeframe.value,bar.open_time,bar.revision)))
        return await (await self._get_pool()).fetchval('''select batch_id::text from market.ingestion_batches
            where provider_id=$1 and external_batch_key=$2 and state='SUCCEEDED' ''',ordered[0].source.provider_id,self._batch_key(asset_class,ordered))

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._guard:
            if self._pool is None:
                import asyncpg

                self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=4)
        return self._pool

    @staticmethod
    def _bar_hash(bar: CanonicalMarketBar) -> str:
        return hashlib.sha256(
            json.dumps(bar.to_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

    @classmethod
    def _batch_key(cls, asset_class: AssetClass, bars: tuple[CanonicalMarketBar, ...]) -> str:
        material = {
            "asset_class": asset_class.value,
            "bars": [cls._bar_hash(bar) for bar in bars],
        }
        return hashlib.sha256(
            json.dumps(material, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

    @staticmethod
    def _quality_status(bars: tuple[CanonicalMarketBar, ...]) -> str:
        return "AVAILABLE" if all(bar.quality_status.value == "AVAILABLE" for bar in bars) else "DEGRADED"
