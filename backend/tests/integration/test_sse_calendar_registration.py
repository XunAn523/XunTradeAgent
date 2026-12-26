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
        assert result['state'] == 'PLAN' and result['trading_days'] == 728
        assert not await connection.fetchval('select exists(select 1 from market.market_calendars where calendar_id=$1)', ref['calendar_id'])
        await register(connection, [instrument], apply=True)
        assert await connection.fetchval('select count(*) from market.market_calendar_sessions where calendar_id=$1', ref['calendar_id']) == 1095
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


@pytest.mark.integration
async def test_calendar_rollover_does_not_mutate_old_binding(fresh_database_url):
    connection = await asyncpg.connect(fresh_database_url)
    try:
        ref = reference_calendar(through=2026)
        instrument = 'EQUITY:CN.SSE:600519'
        # Install the historical binding as a test fixture, even after expiry.
        await connection.execute("""insert into market.market_calendars
            (calendar_id,version,timezone,source,effective_from,effective_to)
            values($1,$2,'Asia/Shanghai',$3,$4,$5)""", ref['calendar_id'],ref['version'],
            ref['source'],ref['effective_from'],ref['effective_to'])
        await connection.execute("""insert into market.instrument_trading_specs(instrument_id,spec_version,
            effective_from,quantity_unit,quantity_increment,min_quantity,price_increment,contract_multiplier,
            market_calendar_id,market_calendar_version)
            values($1,'legacy_fixture',clock_timestamp()-interval '1 day','SHARE',100,100,.01,1,$2,$3)""",
            instrument,ref['calendar_id'],ref['version'])
        query = "select * from market.instrument_trading_specs where instrument_id=$1 and spec_version='legacy_fixture'"
        before = await connection.fetchrow(query,instrument)
        new = await register(connection,[instrument],apply=True)
        assert await connection.fetchrow(query,instrument) == before
        assert await connection.fetchval("""select market_calendar_version from market.instrument_trading_specs
            where instrument_id=$1 order by effective_from desc limit 1""", instrument)==new['version']!=ref['version']
    finally:
        await connection.close()
