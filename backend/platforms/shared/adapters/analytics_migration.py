"""Idempotent historical dispatch and verified report restoration; never re-execute research."""
from datetime import datetime,timezone,timedelta
import json

from platforms.shared.adapters.analytics import AnalyticsStore,canonical
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7


SOURCES={
    'backtest':('trading.versioned_backtest_runs','run_id',"state='SUCCEEDED'",'result_hash'),
    'mining':('factor.mining_runs','run_id',"state='SUCCEEDED'",'request_hash'),
    'user-signal':('strategy.user_strategy_evaluation_runs','run_id','true','input_hash'),
    'paper-signal':('strategy.paper_signal_runs','signal_id','true','result_hash'),
}


async def enqueue_history(store,*,page_size=100,cutoff=None):
    if not 1<=page_size<=1000:raise ValueError('Migration page size must be between 1 and 1000')
    pool=await store.repository.pool()
    cutoff=cutoff or await pool.fetchval('select clock_timestamp()')
    result={}
    for source,(table,key,predicate,fingerprint) in SOURCES.items():
        cursor=None;total=0
        timestamp='processed_at' if source=='paper-signal' else 'created_at'
        while True:
            rows=await pool.fetch('select '+key+','+fingerprint+' from '+table+' where tenant_id=$1::uuid and '+predicate+
                ' and '+timestamp+'<=$2 and ($3::uuid is null or '+key+'>$3::uuid) order by '+key+' limit $4',LOCAL_TENANT_ID,cutoff,cursor,page_size)
            if not rows:break
            async with pool.acquire() as connection,connection.transaction():
                projections=[]
                for row in rows:
                    kind='signal' if source.endswith('signal') else source
                    reference={fingerprint:row[fingerprint]}
                    if kind=='signal':reference['source']='paper' if source=='paper-signal' else 'user'
                    projections.append(await store.enqueue_ref(connection,kind,str(row[key]),reference))
                after=str(rows[-1][key])
                await connection.execute('''insert into core.analytics_migration_batches(batch_id,source_kind,cutoff,cursor_before,cursor_after,row_count,projection_ids)
                    values($1::uuid,$2,$3,$4,$5,$6,$7::uuid[])''',new_uuid7(),source,cutoff,cursor,after,len(rows),projections)
            cursor=after;total+=len(rows)
        result[source]=total
    cursor=None;total=0
    while True:
        rows=await pool.fetch("""select * from core.outbox_events where tenant_id=$1::uuid and event_type='trading.order.changed.v1'
            and created_at<=$2 and ($3::uuid is null or event_id>$3::uuid) order by event_id limit $4""",LOCAL_TENANT_ID,cutoff,cursor,page_size)
        if not rows:break
        async with pool.acquire() as connection,connection.transaction():
            for row in rows:
                # PostgreSQL Outbox stores publication time; the immutable original envelope is unavailable for older events.
                event={name:row[name] for name in ('event_id','tenant_id','event_type','schema_version','correlation_id','causation_id','dedup_key')}
                event['occurred_at']=row['created_at']
                event['time_basis']='OUTBOX_CREATED_AT'
                event['payload']=json.loads(row['payload']) if isinstance(row['payload'],str) else row['payload']
                await store.enqueue_ref(connection,'order',str(event['payload']['order_id']),{'event':json.loads(canonical(event))})
        cursor=str(rows[-1]['event_id']);total+=len(rows)
    result['order-events']=total
    cursor=None;total=0
    while True:
        rows=await pool.fetch("""select distinct a.artifact_id,a.sha256,l.aggregate_type from core.artifact_links l join core.artifacts a using(artifact_id)
            where l.tenant_id=$1::uuid and a.state='READY' and l.created_at<=$2
            and l.aggregate_type in ('factor_revision','factor_run','backtest_run','strategy_signal','agent_snapshot')
            and l.role in ('result','signal','input') and ($3::uuid is null or a.artifact_id>$3::uuid)
            order by a.artifact_id limit $4""",LOCAL_TENANT_ID,cutoff,cursor,page_size)
        if not rows:break
        async with pool.acquire() as connection,connection.transaction():
            for row in rows:
                kind='agent-input' if row['aggregate_type']=='agent_snapshot' else 'legacy'
                await store.enqueue_ref(connection,kind,str(row['artifact_id']),{'artifact_id':str(row['artifact_id']),'sha256':row['sha256']})
        cursor=str(rows[-1]['artifact_id']);total+=len(rows)
    result['legacy-archives']=total
    return result


async def enqueue_bar_history(store,*,page_size=1000,cutoff=None):
    if not 1<=page_size<=1000:raise ValueError('Bar migration page size must be between 1 and 1000')
    import asyncio
    client=await store.facts._get_client()
    result=await asyncio.to_thread(client.query,'''select distinct provider_id,instrument_id,timeframe from market_data.canonical_bar_revisions_v1
        where tenant_id={tenant:UUID} and is_closed=1 order by provider_id,instrument_id,timeframe''',parameters={'tenant':LOCAL_TENANT_ID})
    count=0;pages=0;cutoff=cutoff or datetime.now(timezone.utc)
    for provider,instrument,timeframe in result.result_rows:
        before=cutoff
        while True:
            read=await store.facts.read_closed_bars(provider_id=provider,instrument_id=instrument,timeframe=timeframe,limit=page_size,end_at=before)
            if not read.bars:break
            bars=[bar.to_dict() for bar in read.bars]
            aggregate='history:'+provider+':'+instrument+':'+timeframe+':'+bars[0]['open_time']+':'+bars[-1]['open_time']
            await store.observe('bars',aggregate,{'bars':bars})
            count+=len(bars);pages+=1
            before=read.bars[0].open_time-timedelta(microseconds=1)
    return {'logical_closed_bars':count,'pages':pages}


async def restore_reports(store):
    """Reconstitute exact archived reports before an old application is restarted."""
    from platforms.factor_hub.domain.mining_contracts import canonical_hash
    pool=await store.repository.pool()
    rows=await pool.fetch('''select r.run_id,r.result_hash,p.* from trading.versioned_backtest_runs r
        join core.analytics_projections p on p.projection_id=r.series_projection_id where r.tenant_id=$1::uuid''',LOCAL_TENANT_ID)
    restored=0
    for row in rows:
        body=await store.body(row)
        if canonical_hash(body)!=row['result_hash']:raise ValueError('Archived report differs from its original checksum')
        result=await pool.execute('''update trading.versioned_backtest_runs set result_json=$2::jsonb,series_projection_id=null
            where run_id=$1 and result_hash=$3 and series_projection_id=$4''',row['run_id'],canonical(body),row['result_hash'],row['projection_id'])
        restored+=result=='UPDATE 1'
    return restored
