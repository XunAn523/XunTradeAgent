"""Overlapping pages retain original messages and explicit per-batch references."""
import asyncio
from dataclasses import replace
from datetime import timedelta
import json

import pytest

from platforms.data_hub.adapters.repositories.postgres.market_ingestion_repository import PostgresMarketIngestionRepository
from platforms.data_hub.domain.instrument import AssetClass
from tests.market_consumer_support import bar
from platforms.data_hub.application.data_policy import resolve_profile


async def declare(pool):
    async with pool.acquire() as c,c.transaction():await resolve_profile(c,'parquet_replay','EQUITY')


def rows():
    seed=bar()
    return tuple(replace(seed,open_time=seed.open_time+timedelta(days=index),close_time=seed.close_time+timedelta(days=index)) for index in range(8))


async def test_overlapping_concurrent_pages_reference_one_original_event_each(fresh_database_url):
    writer=PostgresMarketIngestionRepository(fresh_database_url);pool=await writer._get_pool();bars=rows()
    try:
        await declare(pool)
        first=await writer.record_bars(asset_class=AssetClass.EQUITY,bars=bars[:5])
        original=await pool.fetch('select event_id,payload from core.outbox_events order by publication_sequence')
        second,third=await asyncio.gather(writer.record_bars(asset_class=AssetClass.EQUITY,bars=bars[3:]),
            writer.record_bars(asset_class=AssetClass.EQUITY,bars=bars[2:6]))
        assert await pool.fetchval('select count(*) from core.outbox_events')==8
        assert original==await pool.fetch('select event_id,payload from core.outbox_events order by publication_sequence limit 5')
        for batch,page in ((first,bars[:5]),(second,bars[3:]),(third,bars[2:6])):
            links=await pool.fetch('''select l.*,e.payload from market.ingestion_batch_events l join core.outbox_events e using(event_id)
                where l.batch_id=$1::uuid order by ordinal''',batch)
            assert len(links)==len(page)
            assert [json.loads(link['payload'])['bar'] for link in links]==[row.to_dict() for row in page]
            assert [link['bar_hash'] for link in links]==[writer._bar_hash(row) for row in page]
            assert await writer.record_bars(asset_class=AssetClass.EQUITY,bars=page)==batch
        assert await pool.fetchval('select count(*) from market.ingestion_batch_events')==14
        with pytest.raises(Exception,match='immutable'):
            await pool.execute('delete from market.ingestion_batch_events where batch_id=$1::uuid',first)
    finally:await writer.close()


async def test_corrupted_reused_event_cannot_be_admitted_under_a_new_batch(fresh_database_url):
    writer=PostgresMarketIngestionRepository(fresh_database_url);pool=await writer._get_pool();bars=rows()
    try:
        await declare(pool)
        await writer.record_bars(asset_class=AssetClass.EQUITY,bars=bars[:1])
        await pool.execute("update core.outbox_events set payload=jsonb_set(payload,'{bar,open}','\"999\"'::jsonb)")
        with pytest.raises(ValueError,match='CONTENT_DIFFERS'):
            await writer.record_bars(asset_class=AssetClass.EQUITY,bars=(bars[0],bars[-1]))
        assert await pool.fetchval('select count(*) from market.ingestion_batches')==1
        assert await pool.fetchval('select count(*) from core.outbox_events')==1
    finally:await writer.close()
