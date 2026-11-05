"""Authorization must compare database effective times with the database clock."""
from datetime import datetime,timedelta,timezone

import pytest

from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import DataUse,DataUseDeniedError,require_data_use
from tests.market_consumer_support import message


class BehindClock:
    @staticmethod
    def now(tz):
        return datetime.now(tz)-timedelta(seconds=2)


@pytest.mark.integration
async def test_rollback_then_new_profile_does_not_quarantine_due_to_host_clock_skew(consumption,monkeypatch):
    import platforms.data_hub.domain.data_use as policy
    state=consumption
    incoming=message()
    state.matcher.fail=True
    assert (await state.processor.process(incoming))['state']=='WAITING_FOR_DATA'
    assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==0
    state.matcher.fail=False
    monkeypatch.setattr(policy,'datetime',BehindClock)
    result=await state.processor.process(incoming)
    assert result['state']=='SUCCEEDED',result
    assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1


@pytest.mark.integration
async def test_expired_profile_is_denied_even_when_host_clock_would_allow_it(consumption,monkeypatch):
    import platforms.data_hub.domain.data_use as policy
    state=consumption
    async with state.connection.transaction():
        await resolve_profile(state.connection,'parquet_replay','EQUITY')
        await state.connection.execute("""update market.data_profiles set effective_from=clock_timestamp()-interval '10 days',
            effective_to=clock_timestamp()-interval '1 second' where provider_id='parquet_replay'""")
        profile=await resolve_profile(state.connection,'parquet_replay','EQUITY')
        monkeypatch.setattr(policy,'datetime',BehindClock)
        with pytest.raises(DataUseDeniedError):
            require_data_use('parquet_replay',DataUse.PAPER,profile=profile)
