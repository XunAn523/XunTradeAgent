"""Resolve one authorized immutable input and its registered trading calendar."""
from datetime import datetime

from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.data_use import DataUse
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.domain.mining_contracts import MiningRequest
from platforms.factor_hub.domain.research_input import InputProtocol,preflight


async def prepare_input(request:MiningRequest,*,snapshots,connection,snapshot_id=None):
    snapshot_id=snapshot_id or (str(request.snapshot_id) if request.snapshot_id else None)
    if snapshot_id is None:
        try:
            snapshot=await snapshots.create(SnapshotRequest(request.source.provider_id,request.source.instrument_id,
                CanonicalTimeframe.D1,min_bars=request.source.max_bars,max_bars=request.source.max_bars),
                idempotency_key="mining-input:"+request.request_hash())
        except ValueError as exc:
            if str(exc).startswith("insufficient closed bars"):
                return {"state":"WAITING_FOR_DATA","reason":"CLOSED_BARS_PENDING"}
            raise
        snapshot_id=snapshot["snapshot_id"]
    snapshot,bars=await snapshots.read_rows(snapshot_id,DataUse.FACTOR)
    if len(snapshot["members"])!=1 or snapshot["members"][0]["timeframe"]!="1d" or len(bars)>10000:
        raise ValueError("F1 preparation requires one bounded daily series")
    calendar=snapshot["provenance"].get("calendar",{})
    sessions=await connection.fetch("""select min(open_at) as open_at from market.market_calendar_sessions
        where calendar_id=$1 and calendar_version=$2 and is_trading_day
          and trading_date >= $3::timestamptz::date-1 and trading_date <= $4::timestamptz::date+1
        group by trading_date order by open_at""",calendar.get("market_calendar_id","UNKNOWN"),calendar.get("version","UNKNOWN"),
        datetime.fromisoformat(bars[0]["open_time"]),datetime.fromisoformat(bars[-1]["open_time"]))
    first,last=datetime.fromisoformat(bars[0]["open_time"]),datetime.fromisoformat(bars[-1]["open_time"])
    expected=[row["open_at"].isoformat() for row in sessions if row["open_at"] is not None and first<=row["open_at"]<=last]
    report=preflight(list(bars),expected,InputProtocol(**request.split.model_dump()))
    return {"state":"READY" if report["formal_ready"] else "REJECTED","snapshot":snapshot,
            "bars":list(bars),"expected_opens":expected,"preflight":report}
