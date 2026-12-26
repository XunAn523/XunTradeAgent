"""Read-only public collection audit. No provider client, write, retry or model call."""
import argparse
import asyncio
from collections import Counter, defaultdict
import json
from pathlib import Path

import asyncpg

from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.runtime.database import resolve_database_url, resolve_environment_value


# Preserve every original receipt, including those whose redrive succeeded.
TASKS = """
with recursive dead as (
 select dispatch_id,request_hash,payload,created_at,last_error
 from core.dispatch_tasks where tenant_id=$1::uuid and state='DEAD'
 and kind in ('market-interactive','market-detail','market-background')
 order by created_at desc,dispatch_id limit 5001
), chain as (
 select dispatch_id root, dispatch_id current_id, 'DEAD'::text state, 0 depth from dead
 union all
 select c.root,d.dispatch_id,d.state,c.depth+1 from chain c
 join core.collection_redrives r on r.tenant_id=$1::uuid and r.original_dispatch_id=c.current_id
 join core.dispatch_tasks d on d.dispatch_id=r.new_dispatch_id and d.tenant_id=r.tenant_id
 where c.depth<32
), resolved as (
 select root,bool_or(state='SUCCEEDED') recovered,max(depth) depth from chain group by root
)
select d.dispatch_id::text,d.created_at,d.last_error,d.payload->>'kind' job,
 coalesce(payload->>'instrument_id',payload#>>'{bars_query,instrument_id}') instrument,
 coalesce(payload->>'provider_id',payload#>>'{bars_query,provider_id}') provider,
 payload#>>'{bars_query,timeframe}' frame, payload#>>'{bars_query,adjustment}' adjustment,
 payload#>>'{bars_query,limit}' requested, recovered, depth, request_hash
from dead d join resolved r on d.dispatch_id=r.root order by d.created_at,d.dispatch_id
"""

SOURCES = {'eastmoney_public','tencent_cn_public','sina_public','tencent_us_public'}
SNAPSHOTS = {'order-book':'order_book_l1_snapshots_logical_v1','trade-tape':'trade_prints_logical_v1'}


def facts(client, rows):
    """Bound queries by tenant, requested symbols, provider and result size."""
    keys = defaultdict(set)
    for row in rows:
        if row['instrument'] and row['provider'] in SOURCES:
            keys[row['job']].add(row['instrument'])
    evidence = {}
    comparisons = Counter()
    for job, symbols in keys.items():
        if job not in SNAPSHOTS and job != 'bars':
            continue
        if len(symbols) > 500:
            raise ValueError('NARROW_COLLECTION_AUDIT_SCOPE')
        params = dict(tenant=LOCAL_TENANT_ID, symbols=sorted(symbols), providers=sorted(SOURCES))
        predicate = """tenant_id={tenant:UUID} and instrument_id in {symbols:Array(String)}
                       and provider_id in {providers:Array(String)}"""
        settings = dict(max_execution_time=8, max_threads=1, max_result_rows=50000, result_overflow_mode='throw')
        if job in SNAPSHOTS:
            result = client.query(f"""select provider_id,instrument_id,count(),max(observed_at)
                from market_data.{SNAPSHOTS[job]} where {predicate}
                group by provider_id,instrument_id""",parameters=params,settings=settings)
            for provider, instrument, count, last in result.result_rows:
                evidence[provider,instrument,job,None] = (count,last)
            continue
        latest = f"""select provider_id,instrument_id,timeframe,open_time,
              argMax(tuple(close,volume,quality_status,is_closed,turnover,volume_unit),tuple(revision,ingested_at,event_id)) point
            from market_data.canonical_bar_revisions_v1 where {predicate}
            group by provider_id,instrument_id,timeframe,open_time"""
        valid = "point.3='AVAILABLE' and point.4=1"
        result = client.query(f"""select provider_id,instrument_id,timeframe,count(),max(open_time)
            from ({latest}) where {valid} group by provider_id,instrument_id,timeframe""",
            parameters=params,settings=settings)
        for provider, instrument, frame, count, last in result.result_rows:
            evidence[provider,instrument,job,frame] = (count,last)
        # Detect a possible lot/share mismatch. Never modify an archived row on a heuristic.
        review = client.query(f"""select countIf(point.6='SHARE' and point.5>0 and point.2>0
            and toFloat64(point.5) / nullIf(toFloat64(point.2)*toFloat64(point.1),0) between 80 and 120)
            from ({latest}) where {valid} and provider_id='eastmoney_public'""",
            parameters=params,settings=settings)
        comparisons['possible_lot_as_share'] = review.result_rows[0][0]
        # Exact overlaps only. Differences flag a review, never rewrite prices or combine histories.
        result = client.query(f"""select count(),countIf(hi-lo>0.01),countIf(vhi!=vlo) from (
            select instrument_id,timeframe,open_time,max(point.1) hi,min(point.1) lo,
              max(point.2) vhi,min(point.2) vlo from ({latest})
            where {valid} and provider_id in ('eastmoney_public','tencent_cn_public')
            group by instrument_id,timeframe,open_time having uniqExact(provider_id)=2)""",
            parameters=params,settings=settings)
        comparisons.update(dict(zip(('overlaps','price_review','volume_review'), result.result_rows[0])))
    return evidence,dict(comparisons)


def classify(row, available):
    if row['recovered']:
        return 'REDRIVE_SUCCEEDED'
    if row['depth'] >= 32:
        return 'LINEAGE_UNKNOWN'
    if row['provider'] not in SOURCES or not row['instrument']:
        return 'OUT_OF_SCOPE'
    if row['job'] in SNAPSHOTS:
        return 'OBSERVATIONS_ONLY' if available else 'NO_OBSERVATIONS'
    if row['job']!='bars' or row['adjustment']!='NONE' or not row['requested']:
        return 'UNVERIFIABLE'
    if not available:
        return 'NO_CLOSED_BARS'
    return 'BELOW_REQUEST_LIMIT' if available < int(row['requested']) else 'COUNT_SUFFICIENT_ONLY'


async def audit(connection, store):
    async with connection.transaction(readonly=True, isolation='repeatable_read'):
        rows = await connection.fetch(TASKS, LOCAL_TENANT_ID)
        if len(rows)>5000:
            raise ValueError('NARROW_COLLECTION_AUDIT_SCOPE')
        checked = await connection.fetchval('select clock_timestamp()')
    client = await store._get_client()
    evidence, comparisons = await asyncio.to_thread(facts,client,rows)
    items,counts,profiles = [],Counter(),Counter()
    review = {}
    for row in rows:
        scope = row['provider'],row['instrument'],row['job'],row['frame']
        count,last = evidence.get(scope,(0,None))
        state = classify(row,count)
        counts[state] += 1
        if not row['recovered']:
            profiles[row['request_hash']] += 1
            # A rolling latest-N request contains no historical interval. A
            # future successful refresh cannot certify a missed past sample.
            if state in {'BELOW_REQUEST_LIMIT','NO_CLOSED_BARS'}:
                action = 'VERIFY_CLOSED_RANGE_BEFORE_BACKFILL'
            elif row['job'] in SNAPSHOTS:
                action = 'NEXT_LIVE_SAMPLE_ONLY'
            else:
                action = 'CHECK_SCOPE_AND_CONTINUITY'
            review[row['request_hash']] = dict(action=action, occurrences=profiles[row['request_hash']],
                provider=row['provider'], instrument=row['instrument'], timeframe=row['frame'], job=row['job'])
        items.append(dict(row, classification=state,stored_count=count,latest_observation=last))
    return dict(checked_at=checked, scope='CURRENT_INVENTORY_ONLY', receipt_count=len(items),
                unresolved=sum(profiles.values()),distinct_unresolved_requests=len(profiles),
                max_repeats=max(profiles.values(),default=0),counts=dict(counts),compare=comparisons,
                review=list(review.values()),items=items)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path,required=True,help='New local JSON evidence file')
    args = parser.parse_args()
    if args.output.suffix != '.json' or args.output.exists():
        parser.error('Choose a new .json file')
    connection = await asyncpg.connect(resolve_database_url(),command_timeout=15,
                                       server_settings={'default_transaction_read_only':'on'})
    store = ClickHouseMarketFactStore(resolve_environment_value('CLICKHOUSE_URL'),
            resolve_environment_value('CLICKHOUSE_USER'),resolve_environment_value('CLICKHOUSE_PASSWORD'))
    try:
        result = await audit(connection,store)
    finally:
        await connection.close()
        await store.close()
    with args.output.open('x',encoding='utf8') as file:
        json.dump(result,file,default=str,indent=2)
    print(json.dumps({k:v for k,v in result.items() if k not in ('items','review')},default=str))


if __name__=='__main__':
    asyncio.run(main())
