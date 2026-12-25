from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from platforms.data_hub.application.watchlist_sampling import session_open, schedule_slot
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
