from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from platforms.data_hub.application.watchlist_sampling import session_open, schedule_slot
from platforms.data_hub.application import watchlist_calendar as calendars
from platforms.data_hub.application.tick_history import tick_history
from platforms.shared.adapters.analytics_compatibility import compatibility_rows


@pytest.mark.parametrize("instrument,now,expected", [
    ("EQUITY:CN.SSE:600519", "2026-12-25T09:30:00+08:00", True),
    ("EQUITY:CN.SSE:600519", "2026-12-25T11:30:00+08:00", False),
    ("EQUITY:CN.SZSE:000001", "2026-12-25T13:00:00+08:00", True),
    ("EQUITY:CN.BSE:920000", "2026-12-25T15:00:00+08:00", False),
    ("FUTURE:CN.SHF:AU0", "2026-12-26T01:10:00+08:00", True),
    ("FUTURE:CN.SHF:RB0", "2026-12-25T23:30:00+08:00", False),
    ("FUTURE:CN.CFFEX:IF0", "2026-12-25T21:45:00+08:00", False),
    ("FX_SPOT:OTC.FX:EURUSD", "2026-12-27T15:00:00-05:00", False),
    ("FX_SPOT:OTC.FX:EURUSD", "2026-12-27T17:00:00-05:00", True),
    ("EQUITY:US.NASDAQ:AAPL", "2026-12-25T10:00:00-05:00", False),
    ("EQUITY:US.NASDAQ:AAPL", "2026-07-06T13:31:00+00:00", True),
])
def test_sampling_window(instrument, now, expected):
    assert session_open(instrument, datetime.fromisoformat(now), True) is expected


@pytest.mark.parametrize("day", [
    "2027-01-01", "2027-02-05", "2027-02-12", "2027-02-14", "2027-04-05",
    "2027-05-05", "2027-05-08", "2027-06-09", "2027-09-15", "2027-10-07", "2027-10-09",
])
def test_reviewed_cn_holidays_and_weekend_makeup_days_override_legacy_flags(day):
    for venue in ("SSE", "SZSE", "BSE"):
        for recorded in (None, True):
            assert not session_open(f"EQUITY:CN.{venue}:600519", datetime.fromisoformat(day+"T10:00:00+08:00"), recorded)


def test_cn_day_veto_and_missing_pg_use_bounded_reference():
    now = datetime.fromisoformat("2027-02-15T10:00:00+08:00")
    assert session_open("EQUITY:CN.SSE:600519", now, None)
    assert not session_open("EQUITY:CN.SSE:600519", now, False)
    assert calendars.sampling_window("EQUITY:CN.SZSE:000001", now).approximate
    assert not calendars.sampling_window("EQUITY:CN.SSE:600519", now).approximate


@pytest.mark.parametrize("day", [
    "2025-01-09", "2026-07-03", "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26",
    "2027-05-31", "2027-06-18", "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
])
def test_us_cash_exchange_holidays(day):
    assert not session_open("EQUITY:US.NASDAQ:MSFT", datetime.fromisoformat(day+"T16:30:00Z"), True)


@pytest.mark.parametrize("stamp,expected", [
    ("2026-12-24T18:00:00Z", False),
    ("2027-03-12T14:29:59Z", False), ("2027-03-12T14:30:00Z", True),
    ("2027-03-15T13:30:00Z", True), ("2027-03-15T20:00:00Z", False),
    ("2027-11-05T13:30:00Z", True), ("2027-11-08T13:30:00Z", False),
    ("2027-11-26T17:59:59Z", True), ("2027-11-26T18:00:00Z", False),
    ("2027-12-31T20:59:59Z", True),
])
def test_us_clock_changes_and_early_close(stamp, expected):
    result = calendars.sampling_window("EQUITY:US.NYSE:BABA", datetime.fromisoformat(stamp), False)
    assert result.active is expected and not result.approximate
    assert result.purpose == "DISPLAY_ONLY"


@pytest.mark.parametrize("stamp", [
    "2026-12-31T21:00", "2027-01-01T00:30", "2027-02-04T21:00", "2027-02-15T01:30",
    "2027-04-02T22:20", "2027-04-03T02:00", "2027-04-30T21:00", "2027-06-08T21:00",
    "2027-09-14T21:00", "2027-09-30T21:00", "2027-10-08T01:00", "2027-12-31T21:00",
])
def test_suppressed_or_unconfirmed_futures_nights(stamp):
    assert not session_open("FUTURE:CN.SHF:AU0", datetime.fromisoformat(stamp+"+08:00"), True)


@pytest.mark.parametrize("contract,stamp,expected", [
    ("SHF:AU0", "2027-02-15T21:00", True), ("INE:SC0", "2027-02-16T02:30", False),
    ("SHF:CU0", "2027-02-16T01:00", False), ("SHF:AL0", "2027-02-16T00:59", True),
    ("SHF:RB0", "2027-02-16T23:00", False), ("ZCE:TA0", "2027-02-16T22:59", True),
    ("ZCE:MA0", "2027-02-16T10:15", False), ("CFFEX:IF0", "2027-02-16T13:00", True),
    ("CFFEX:IC0", "2027-02-16T21:02", False), ("FUTURES:XX0", "2027-02-16T21:05", False),
])
def test_contract_windows_do_not_grant_execution(contract, stamp, expected):
    result = calendars.sampling_window("FUTURE:CN."+contract, datetime.fromisoformat(stamp+"+08:00"))
    assert result.active is expected and result.approximate and result.purpose == "DISPLAY_ONLY"


@pytest.mark.parametrize("stamp,expected", [
    ("2026-12-25T10:05:00-05:00", False), ("2027-01-01T09:15:00-05:00", False),
    ("2027-03-14T20:59:59Z", False), ("2027-03-14T21:00:00Z", True),
    ("2027-11-07T21:59:59Z", False), ("2027-11-07T22:00:00Z", True),
    ("2027-12-24T22:00:00Z", False),
])
def test_fx_sampling_is_only_an_indicative_week(stamp, expected):
    result = calendars.sampling_window("FX_SPOT:OTC.FX:EURUSD", datetime.fromisoformat(stamp))
    assert result.active is expected and result.approximate and result.purpose == "DISPLAY_ONLY"


@pytest.mark.parametrize("instrument", [
    "EQUITY:CN.SSE:600519", "FUTURE:CN.SHF:AU0", "FX_SPOT:OTC.FX:EURUSD", "EQUITY:US.NASDAQ:AAPL",
])
def test_unreviewed_year_and_missing_calendar_pause_sampling(instrument, monkeypatch, tmp_path):
    clock = "+08:00" if ":CN." in instrument else "-05:00"
    unknown = calendars.sampling_window(instrument, datetime.fromisoformat("2028-01-04T10:00"+clock), True)
    assert not unknown.active and unknown.basis == "OUTSIDE_REVIEWED_YEARS"
    monkeypatch.setattr(calendars, "DATA", tmp_path)
    calendars._sessions.cache_clear()
    calendars._sse_closures.cache_clear()
    missing = calendars.sampling_window(instrument, datetime.fromisoformat("2027-01-04T10:00"+clock), True)
    assert not missing.active and missing.basis == "REFERENCE_UNAVAILABLE"


def test_after_midnight_belongs_to_previous_open_session():
    saturday = datetime.fromisoformat("2027-01-09T01:00+08:00")
    assert calendars.sampling_window("FUTURE:CN.SHF:AU0", saturday, False, previous_china_day=True).active
    assert not calendars.sampling_window("FUTURE:CN.SHF:AU0", saturday, False, previous_china_day=False).active


async def test_sampling_paces_and_uses_calendar():
    item = SimpleNamespace(instrument_id="EQUITY:CN.SSE:600519", provider_id="eastmoney_public")
    pool = SimpleNamespace(fetchval=AsyncMock(return_value=False))
    service = SimpleNamespace(_watchlist=SimpleNamespace(subscriptions=AsyncMock(return_value=[item])),
                              _dispatch=SimpleNamespace(pool=AsyncMock(return_value=pool)), sample=AsyncMock())
    moment = datetime.fromisoformat("2026-12-25T10:00:00+08:00")
    await schedule_slot(service, moment)
    service.sample.assert_not_called()
    pool.fetchval.return_value = True
    for second in range(0, 30, 5):
        await schedule_slot(service, moment.replace(second=second))
    service.sample.assert_awaited_once_with("tencent_cn_public", item.instrument_id, int(moment.timestamp()) // 5, tape=True)


def test_public_l1_projection_never_creates_trades_or_zero_sizes():
    body = dict(instrument_id="FX_SPOT:OTC.FX:EURUSD", provider_id="sina_public",
                observed_at="2026-12-25T10:00:00+00:00", bids=[dict(level=1, price="1.1")], asks=[])
    def projections():
        return list(compatibility_rows("00000000-0000-0000-0000-000000000001", "book", body, None))
    quote, book = projections()
    assert "quote_ticks" in quote[0] and "order_book" in book[0]
    assert dict(zip(quote[1], quote[2][0]))["bid_size"] is None
    body["snapshot_status"] = "LAST_VALID_SNAPSHOT"
    assert len(projections()) == 1


async def test_unavailable_trades_are_not_derived_from_quotes():
    provider = SimpleNamespace(capabilities=lambda: SimpleNamespace(supported_data_kinds=[]))
    service = SimpleNamespace(providers=SimpleNamespace(create=lambda _: provider), history_reader=AsyncMock())
    rows = await tick_history(service, 'sina_public', 'FUTURE:CN.SHF:AU0', 'trade', 10)
    assert rows['state'] == 'UNSUPPORTED' and rows['rows'] == []
    service.history_reader.read_ticks.assert_not_called()
