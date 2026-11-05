import asyncio
from types import SimpleNamespace
import sys
import threading

import pytest

from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore


async def test_client_bootstrap_is_nonblocking_serialized_and_preserves_tls(monkeypatch):
    release=threading.Event()
    calls=[]
    client=SimpleNamespace(close=lambda:None)
    def create(**kwargs):
        calls.append(kwargs)
        assert release.wait(timeout=1),'synchronous bootstrap blocked the event loop heartbeat'
        return client
    monkeypatch.setitem(sys.modules,'clickhouse_connect',SimpleNamespace(get_client=create))
    store=ClickHouseMarketFactStore('https://example.invalid:8443/ch-proxy','test-user','test-only',
        connect_timeout=2,read_timeout=3,query_retries=0)
    async def heartbeat():
        await asyncio.sleep(.01)
        release.set()
    try:
        first,second,_=await asyncio.gather(store._get_client(),store._get_client(),heartbeat())
        assert first is second is client and len(calls)==1
        assert calls[0]['secure'] is True and calls[0]['host']=='example.invalid' and calls[0]['port']==8443
        assert calls[0]['proxy_path']=='/ch-proxy' and calls[0]['send_receive_timeout']==3 and calls[0]['query_retries']==0
    finally:
        release.set()
        await store.close()


async def test_endpoint_credentials_are_rejected_without_disclosing_them(monkeypatch):
    monkeypatch.setitem(sys.modules,'clickhouse_connect',SimpleNamespace(get_client=lambda **kwargs:None))
    store=ClickHouseMarketFactStore('https://user:do-not-disclose@example.invalid','separate-user','test-only')
    with pytest.raises(ValueError) as result:
        await store._get_client()
    assert 'do-not-disclose' not in str(result.value)
