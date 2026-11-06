import asyncio
from dataclasses import replace
from datetime import timedelta
import json
from pathlib import Path
from uuid import uuid4

import pytest

from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository,LOCAL_TENANT_ID
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.market_stream import market_stream_key
from tests.market_consumer_support import bar


async def append(repository,index,*,provider='parquet_replay',connection=None):
    current=bar()
    item=replace(current,open_time=current.open_time+timedelta(days=index),close_time=current.close_time+timedelta(days=index),
        source=replace(current.source,provider_id=provider))
    event=EventEnvelope.create('market.raw.normalized.v1',{'asset_class':'EQUITY','ingestion_batch_id':str(uuid4()),'bar':item.to_dict()},
        dedup_key='controlled:'+str(uuid4()),tenant_id=LOCAL_TENANT_ID)
    await repository.append(event,aggregate_type='market_bar',aggregate_id=f'{item.instrument_id}:1d',connection=connection)
    return event


@pytest.mark.integration
async def test_postgres_and_python_use_the_same_tenant_and_source_partition_identity(fresh_database_url):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    repository=PostgresOutboxRepository(fresh_database_url)
    try:
        one=await append(repository,0,provider='control|测试 "雪"')
        two=await append(repository,1,provider='control|测试 "雪"')
        other=await append(repository,0,provider='other-source')
        rows=await connection.fetch('select stream_key,publication_sequence from core.outbox_events order by publication_sequence')
        assert rows[0]['stream_key']==rows[1]['stream_key']==market_stream_key(LOCAL_TENANT_ID,one.event_type,one.payload)
        assert rows[2]['stream_key']!=rows[1]['stream_key']
        assert rows[0]['publication_sequence']<rows[1]['publication_sequence']<rows[2]['publication_sequence']
        assert one.dedup_key!=two.dedup_key and other.event_id!=one.event_id
        for event in (one,other):
            closed={'provider_id':event.payload['bar']['source']['provider_id'],'instrument_id':bar().instrument_id,'timeframe':'1d'}
            assert market_stream_key(LOCAL_TENANT_ID,'market.bar.closed.v1',closed)==market_stream_key(LOCAL_TENANT_ID,event.event_type,event.payload)
    finally:
        await repository.close(); await connection.close()


@pytest.mark.integration
async def test_publishers_cannot_pass_leased_failed_or_dead_stream_heads(fresh_database_url):
    import asyncpg
    from scripts.replay_outbox_dead_letters import replay
    connection=await asyncpg.connect(fresh_database_url)
    repository=PostgresOutboxRepository(fresh_database_url)
    try:
        series=[await append(repository,index) for index in range(3)]
        other=await append(repository,0,provider='other-source')
        batches=await asyncio.gather(*(repository.lease_batch(worker_id=f'publisher-{index}',limit=100) for index in range(4)))
        heads=[row for batch in batches for row in batch]
        assert {row.event_id for row in heads}=={series[0].event_id,other.event_id}
        owned=next(row for row in heads if row.event_id==series[0].event_id)
        separate=next(row for row in heads if row.event_id==other.event_id)
        assert await repository.mark_failed(owned.event_id,owned.lease_token,max_retries=2)
        assert await repository.lease_batch(worker_id='cannot-pass-backoff')==[]
        assert await repository.mark_published(separate.event_id,separate.lease_token)
        await connection.execute('update core.outbox_events set next_attempt_at=now() where event_id=$1::uuid',owned.event_id)
        retried=(await repository.lease_batch(worker_id='retry-head',max_retries=2))[0]
        assert retried.event_id==series[0].event_id
        assert await repository.mark_failed(retried.event_id,retried.lease_token,max_retries=2)
        assert await repository.lease_batch(worker_id='cannot-pass-dead')==[]
        assert await replay(database_url=fresh_database_url,limit=1,event_id=owned.event_id,reason='controlled stream recovery')==1
        for expected in series:
            current=(await repository.lease_batch(worker_id='recovered',limit=100))[0]
            assert current.event_id==expected.event_id
            assert await repository.mark_published(current.event_id,current.lease_token)
        assert await repository.lease_batch(worker_id='done')==[]
    finally:
        await repository.close(); await connection.close()


@pytest.mark.integration
async def test_stream_sequence_is_allocated_after_commit_serialization_lock(fresh_database_url):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    repository=PostgresOutboxRepository(fresh_database_url)
    try:
        await repository._get_pool()
        scope=market_stream_key(LOCAL_TENANT_ID,'market.raw.normalized.v1',{'bar':bar().to_dict()})
        async with connection.transaction():
            await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','outbox-stream:market.raw.normalized.v1:'+scope)
            later=asyncio.create_task(append(repository,1))
            for _ in range(200):
                await connection.execute('select pg_stat_clear_snapshot()')
                waiting=await connection.fetchval("""select exists(select 1 from pg_locks l join pg_stat_activity a using(pid)
                    where a.datname=current_database() and l.locktype='advisory' and not l.granted)""")
                if waiting:
                    break
                await asyncio.sleep(.01)
            assert waiting
            assert not later.done()
            first=await append(repository,0,connection=connection)
        second=await later
        rows=await connection.fetch('select event_id::text from core.outbox_events order by publication_sequence')
        assert [row['event_id'] for row in rows]==[first.event_id,second.event_id]
        assert [row.event_id for row in await repository.lease_batch(worker_id='first-visible')]==[first.event_id]
    finally:
        await repository.close(); await connection.close()


@pytest.mark.integration
@pytest.mark.parametrize('fresh_database_url',['0034'],indirect=True)
async def test_old_market_rows_gain_stable_order_without_payload_or_attempt_rewrites(fresh_database_url):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    repository=PostgresOutboxRepository(fresh_database_url)
    try:
        newest=await append(repository,2)
        oldest=await append(repository,0)
        middle=await append(repository,1)
        invalid=EventEnvelope.create('market.raw.normalized.v1',{'bar':{**bar().to_dict(),'open_time':'not-a-timestamp'}},
            dedup_key='legacy-invalid-time',tenant_id=LOCAL_TENANT_ID)
        await repository.append(invalid,aggregate_type='market_bar',aggregate_id='legacy-invalid')
        original=await connection.fetch('select event_id,payload,publish_status,lease_count from core.outbox_events order by event_id')
        migration=(Path(__file__).resolve().parents[2]/'migrations/0035_ordered_market_publication.sql').read_text(encoding='utf-8')
        expected=[oldest.event_id,middle.event_id,newest.event_id,invalid.event_id]
        for _ in range(2):
            await connection.execute(migration)
            rows=await connection.fetch('select event_id::text from core.outbox_events order by publication_sequence')
            assert [row['event_id'] for row in rows]==expected
            assert original==await connection.fetch('select event_id,payload,publish_status,lease_count from core.outbox_events order by event_id')
        extra=await append(repository,3)
        assert await connection.fetchval('select event_id::text from core.outbox_events order by publication_sequence desc limit 1')==extra.event_id
    finally:
        await repository.close(); await connection.close()


@pytest.mark.integration
async def test_ingestion_sorts_batch_and_reversed_retry_keeps_original_events(fresh_database_url):
    import asyncpg
    from platforms.data_hub.adapters.repositories.postgres.market_ingestion_repository import PostgresMarketIngestionRepository
    from platforms.data_hub.application.data_policy import resolve_profile
    from platforms.data_hub.domain.instrument import AssetClass
    connection=await asyncpg.connect(fresh_database_url)
    repository=PostgresMarketIngestionRepository(fresh_database_url)
    try:
        async with connection.transaction():
            await resolve_profile(connection,'parquet_replay','EQUITY')
        current=bar()
        rows=tuple(replace(current,open_time=current.open_time+timedelta(days=index),close_time=current.close_time+timedelta(days=index)) for index in range(3))
        first=await repository.record_bars(asset_class=AssetClass.EQUITY,bars=tuple(reversed(rows)))
        assert await repository.record_bars(asset_class=AssetClass.EQUITY,bars=rows)==first
        actual=await connection.fetch('select payload from core.outbox_events order by publication_sequence')
        assert [json.loads(row['payload'])['bar']['open_time'] for row in actual]==[row.open_time.isoformat() for row in rows]
        assert await connection.fetchval('select count(*) from market.ingestion_batches')==1
    finally:
        await repository.close(); await connection.close()
