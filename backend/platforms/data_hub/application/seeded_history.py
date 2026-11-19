"""Causal seed + exact closed facts composition shared by execution consumers."""
from datetime import datetime,timedelta
from decimal import Decimal
import hashlib
import json

from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar,BarSource
from platforms.data_hub.domain.data_use import DataUse
from platforms.data_hub.domain.quality import QualityStatus
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead


class SeededHistoryNotReady(RuntimeError):pass


def canonical_bar_from_row(row):
    return CanonicalMarketBar(instrument_id=row['instrument_id'],timeframe=CanonicalTimeframe(row['timeframe']),
        open_time=datetime.fromisoformat(row['open_time']),close_time=datetime.fromisoformat(row['close_time']),
        **{name:Decimal(row[name]) for name in ('open','high','low','close')},
        volume=Decimal(row['volume']) if row['volume'] is not None else None,
        turnover=Decimal(row['turnover']) if row['turnover'] is not None else None,
        price_currency=row['price_currency'],price_basis=row['price_basis'],volume_unit=row['volume_unit'],
        is_closed=row['is_closed'],source=BarSource(**row['source']),revision=row['revision'],quality_status=QualityStatus(row['quality_status']),
        derived_from_timeframe=CanonicalTimeframe(row['derived_from_timeframe']) if row['derived_from_timeframe'] else None)


async def compose_seeded_history(*,snapshots,reader,pool,binding_id,seed_snapshot_id,seed_snapshot_hash,
                                 source_proof,history_limit,bar,key_prefix='paper-history',not_ready=SeededHistoryNotReady):
    seed,seed_rows=await snapshots.read_rows(str(seed_snapshot_id),DataUse.PAPER)
    await snapshots.authorize(str(seed_snapshot_id),DataUse.FACTOR)
    if seed['snapshot_hash']!=seed_snapshot_hash:raise ValueError('PAPER_SEED_IDENTITY_CHANGED')
    seed_bars=tuple(canonical_bar_from_row(row) for row in seed_rows)
    if len(seed_bars)>=history_limit:raise ValueError('PAPER_HISTORY_REFRESH_REQUIRED')
    if seed_bars[-1].close_time>=bar.close_time:raise ValueError('PAPER_SEED_EXTENDS_AFTER_DECISION')
    history=await reader.read_closed_bars(provider_id=bar.source.provider_id,instrument_id=bar.instrument_id,timeframe=bar.timeframe.value,
        start_at=seed_bars[-1].open_time+timedelta(microseconds=1),end_at=bar.open_time,limit=history_limit-len(seed_bars)+1)
    if not history.bars or history.bars[-1].to_dict()!=bar.to_dict():raise not_ready('Exact decision history is not yet visible')
    bars=seed_bars+history.bars
    if len(bars)>history_limit:raise ValueError('PAPER_HISTORY_REFRESH_REQUIRED')
    if any(row.source!=seed_bars[0].source or row.quality_status!=QualityStatus.AVAILABLE for row in bars):
        raise ValueError('PAPER_HISTORY_SOURCE_VERSION_OR_QUALITY_CHANGED')
    calendar=source_proof['calendar']
    sessions=await pool.fetch('''select open_at,close_at from market.market_calendar_sessions
        where calendar_id=$1 and calendar_version=$2 and is_trading_day and open_at>=$3 and open_at<=$4 order by open_at limit 10001''',
        calendar['market_calendar_id'],calendar['version'],bars[0].open_time,bar.open_time)
    if [(row['open_at'],row['close_at']) for row in sessions]!=[(row.open_time,row.close_time) for row in bars]:
        raise not_ready('Registered decision history is incomplete')
    request=SnapshotRequest(bar.source.provider_id,bar.instrument_id,bar.timeframe,min_bars=1,max_bars=history_limit,start_at=bars[0].open_time,end_at=bar.open_time)
    frozen=HistoryRead(bars,{row.open_time.isoformat():row.revision for row in bars},{'AVAILABLE':len(bars)},'PAPER_SEED_AND_EXACT_FACTS')
    digest=lambda value:hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
    key=key_prefix+':'+digest({'binding_id':str(binding_id),'seed':seed_snapshot_hash,'bar':digest(bar.to_dict())})
    snapshot=await snapshots.create(request,idempotency_key=key,frozen_history=frozen)
    snapshot,rows=await snapshots.read_rows(snapshot['snapshot_id'],DataUse.PAPER)
    if rows[-1]!=bar.to_dict():raise ValueError('PAPER_FROZEN_DECISION_CHANGED')
    return snapshot,rows
