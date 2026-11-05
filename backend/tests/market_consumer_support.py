"""Controlled canonical facts and a deliberately non-idempotent SQL test effect."""
from datetime import datetime,timedelta,timezone
from decimal import Decimal
import json
from types import SimpleNamespace
from uuid import uuid4

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar,BarSource
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead


def bar():
    at=datetime(2025,1,2,1,30,tzinfo=timezone.utc)
    return CanonicalMarketBar('EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,at,at+timedelta(hours=5,minutes=30),
        Decimal('10'),Decimal('11'),Decimal('9'),Decimal('10.5'),Decimal('100000'),Decimal('1000000'),
        'CNY','LAST','SHARE',True,BarSource('parquet_replay','controlled-f1','mapping-v1','canonical-v1'))


def message(*,offset=0,partition=0,reference=None,event_id=None):
    item=bar()
    envelope={'event_id':event_id or str(uuid4()),'event_type':'market.bar.closed.v1','schema_version':1,
        'occurred_at':item.close_time.isoformat(),'correlation_id':str(uuid4()),'dedup_key':'controlled-bar',
        'payload':reference or {'provider_id':item.source.provider_id,'instrument_id':item.instrument_id,
            'timeframe':item.timeframe.value,'open_time':item.open_time.isoformat(),'revision':item.revision}}
    return SimpleNamespace(topic='market.bar.closed.v1',partition=partition,offset=offset,value=json.dumps(envelope).encode())


class Reader:
    def __init__(self,*,missing=0,item=None):
        self.missing,self.item=missing,item or bar()
        self.queries=[]
    async def read_closed_bars(self,**query):
        self.queries.append(query)
        bars=() if len(self.queries)<=self.missing else (self.item,)
        return HistoryRead(bars,{}, {})


class TransactionalEffects:
    def __init__(self):
        self.fail=False
        self.calls=0
    async def match_closed_bar(self,item,*,connection):
        assert connection.is_in_transaction()
        self.calls+=1
        await connection.execute('insert into core.test_consumer_effects(value) values (1)')
        if self.fail:
            raise RuntimeError('controlled failure after business write')
        return 1
