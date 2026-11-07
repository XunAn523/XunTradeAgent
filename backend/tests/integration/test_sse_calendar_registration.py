import asyncpg
import pytest

from scripts.register_sse_calendar import register, reference_calendar


@pytest.mark.integration
async def test_reviewed_calendar_plan_apply_repeat_and_tamper_rejection(fresh_database_url):
    connection = await asyncpg.connect(fresh_database_url)
    try:
        ref = reference_calendar(); instrument = 'EQUITY:CN.SSE:600519'
        old_specs = await connection.fetchval('select count(*) from market.instrument_trading_specs')
        result = await register(connection, [instrument])
        assert result['state'] == 'PLAN' and result['trading_days'] == 485
        assert not await connection.fetchval('select exists(select 1 from market.market_calendars where calendar_id=$1)', ref['calendar_id'])
        await register(connection, [instrument], apply=True)
        assert await connection.fetchval('select count(*) from market.market_calendar_sessions where calendar_id=$1', ref['calendar_id']) == 730
        assert await connection.fetchval('select count(*) from market.instrument_trading_specs') == old_specs + 1
        original = await connection.fetch('select * from market.instrument_trading_specs order by instrument_id,spec_version')
        await register(connection, [instrument], apply=True)
        assert await connection.fetch('select * from market.instrument_trading_specs order by instrument_id,spec_version') == original
        await connection.execute("update market.market_calendar_sessions set is_trading_day=true where calendar_id=$1 and trading_date='2026-02-23'", ref['calendar_id'])
        with pytest.raises(ValueError, match='immutable'): await register(connection, [instrument], apply=True)
    finally: await connection.close()


@pytest.mark.integration
async def test_ended_spec_is_preserved_and_not_silently_reactivated(fresh_database_url):
    connection = await asyncpg.connect(fresh_database_url)
    try:
        await register(connection, ['EQUITY:CN.SSE:600519'], apply=True)
        await connection.execute("update market.instrument_trading_specs set effective_to=effective_from+interval '1 microsecond' where spec_version like 'sse-ordinary-daily-v1:%'")
        before = await connection.fetch('select * from market.instrument_trading_specs order by instrument_id,spec_version')
        with pytest.raises(ValueError, match='has ended'):
            await register(connection, ['EQUITY:CN.SSE:600519'], apply=True)
        assert await connection.fetch('select * from market.instrument_trading_specs order by instrument_id,spec_version') == before
    finally: await connection.close()


@pytest.mark.integration
async def test_invalid_instrument_does_not_publish_partial_calendar(fresh_database_url):
    connection = await asyncpg.connect(fresh_database_url)
    try:
        ref = reference_calendar()
        with pytest.raises(ValueError, match='missing'): await register(connection, ['EQUITY:CN.SSE:605999'], apply=True)
        assert not await connection.fetchval('select exists(select 1 from market.market_calendars where calendar_id=$1)', ref['calendar_id'])
    finally: await connection.close()
