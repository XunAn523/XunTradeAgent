import asyncpg
import pytest
from scripts.synthetic_paper_feed import initialize, emit, LABEL, INSTRUMENT
from platforms.data_hub.adapters.repositories.postgres.market_ingestion_repository import PostgresMarketIngestionRepository
from scripts.paper_trial_status import observe


@pytest.mark.integration
async def test_seed_replay_keeps_original_batch_and_follow_waits_for_real_close(fresh_database_url):
    connection = await asyncpg.connect(fresh_database_url)
    writer = PostgresMarketIngestionRepository(fresh_database_url)
    try:
        marker = dict(await initialize(connection))
        assert marker == dict(await initialize(connection))
        first = await emit(connection, writer, seed=True)
        again = await emit(connection, writer, seed=True)
        assert first['emitted_bars'] == again['emitted_bars'] == 300
        assert first['batch_id'] == again['batch_id']
        assert await connection.fetchval('select count(*) from core.outbox_events') == 300
        follow = await emit(connection, writer)
        assert follow['emitted_bars'] == 0 and follow['state'] == 'WAITING_FOR_REAL_SESSION_CLOSE'
        assert await connection.fetchval('select display_name from market.instruments where instrument_id=$1', INSTRUMENT) == LABEL
        assert await connection.fetchval('select count(*) from trading.orders') == 0
        status = await observe(connection)
        assert status['state'] == 'OBSERVING' and status['observed_sessions'] == []
        await connection.execute('update trading.account_balances set available_cash=available_cash-1')
        assert (await observe(connection))['state'] == 'RECONCILIATION_FAILED'
        await connection.execute("update core.synthetic_paper_trial set calendar_version='changed'")
        with pytest.raises(ValueError, match='identity'): await emit(connection, writer)
        assert await connection.fetchval('select count(*) from core.outbox_events') == 300
    finally:
        await writer.close(); await connection.close()


async def test_second_registered_stream_retains_marker_and_has_its_own_watermark(fresh_database_url):
    connection=await asyncpg.connect(fresh_database_url);writer=PostgresMarketIngestionRepository(fresh_database_url)
    try:
        marker=dict(await initialize(connection))
        one=await emit(connection,writer,seed=True)
        two=await emit(connection,writer,seed=True,instrument_id='EQUITY:CN.SSE:600036',registered_calendar=True)
        again=await emit(connection,writer,seed=True,instrument_id='EQUITY:CN.SSE:600036',registered_calendar=True)
        assert marker==dict(await connection.fetchrow('select * from core.synthetic_paper_trial where singleton'))
        assert two['batch_id']==again['batch_id'] and one['batch_id']!=two['batch_id']
        assert await connection.fetchval('select count(*) from market.ingestion_watermarks')==2
        assert await connection.fetchval('select count(*) from market.ingestion_batch_events')==600
        assert (await emit(connection,writer,instrument_id='EQUITY:CN.SSE:600036',registered_calendar=True))['emitted_bars']==0
        assert await connection.fetchval('select count(*) from trading.orders')==0
    finally:await writer.close();await connection.close()
