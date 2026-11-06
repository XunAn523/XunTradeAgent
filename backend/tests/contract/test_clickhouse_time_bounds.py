from datetime import datetime,timedelta,timezone
from types import SimpleNamespace

import pytest

from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore


@pytest.mark.parametrize('fraction',[1,123000,999999])
@pytest.mark.parametrize('offset',[0,8])
async def test_actual_driver_binding_preserves_microsecond_bounds_and_utc(fraction,offset):
    pytest.importorskip('clickhouse_connect')
    from clickhouse_connect.driver.binding import bind_query
    start=datetime(2025,1,2,1,30,0,fraction,tzinfo=timezone.utc)
    end=start+timedelta(microseconds=1)
    supplied_timezone=timezone(timedelta(hours=offset))
    captured=[]
    def query(sql,parameters):
        _,actual=bind_query(sql,parameters,timezone.utc)
        captured.append(actual)
        return SimpleNamespace(column_names=[],result_rows=[])
    store=ClickHouseMarketFactStore('http://127.0.0.1:1','test','test-only')
    store._client=SimpleNamespace(query=query)
    try:
        await store.read_closed_bars(provider_id='controlled',instrument_id='EQUITY:TEST:BOUNDS',timeframe='1d',limit=1,
            start_at=start.astimezone(supplied_timezone),end_at=end.astimezone(supplied_timezone))
        assert captured[0]['param_start_at']==start.strftime('%Y-%m-%d %H:%M:%S.%f')
        assert captured[0]['param_end_at']==end.strftime('%Y-%m-%d %H:%M:%S.%f')
    finally:await store.close()
