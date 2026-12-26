"""Collection outcomes and bounded stored-data freshness; never fetch a provider."""
import asyncio
from datetime import datetime,timezone
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore


def source_rating(outcomes, p95):
    """Public display routing only. Terminal delivery latency includes queueing."""
    if not outcomes:
        return dict(health_score=None, health_state='UNKNOWN', recent_samples=0,
                    delivery_p95_seconds=None)
    lag = max(0., float(p95 or 0))
    reliability = outcomes.count('SUCCEEDED') / len(outcomes)
    score = round(100 * reliability / (1 + min(lag, 300) / 300))
    if len(outcomes) < 3:
        state = 'UNKNOWN'
    elif outcomes[:3] == ['DEAD'] * 3:
        state = 'OPEN'
    else:
        state = 'HEALTHY' if score >= 80 else 'DEGRADED'
    return dict(health_score=score, health_state=state, recent_samples=len(outcomes),
                delivery_p95_seconds=round(lag, 3))


async def recent_outcomes(connection):
    # Cap the history per provider and data type. A stale sample is a no-op
    # delivery, so do not count scheduled sampling as interactive success.
    rows = await connection.fetch("""
        with recent as (
          select coalesce(payload->>'provider_id',payload#>>'{bars_query,provider_id}') provider,
                 payload->>'kind' job, state, completed_at, dispatch_id,
                 extract(epoch from completed_at-created_at) as latency
          from core.dispatch_tasks
          where tenant_id=$1::uuid and kind in ('market-detail','market-interactive')
            and state in ('SUCCEEDED','DEAD') and completed_at >= now()-interval '24 hours'
            and coalesce(payload->>'key','') not like 'sample:%'
        ), numbered as (
          select *,row_number() over(partition by provider,job order by completed_at desc,dispatch_id desc) n
          from recent where provider is not null
        )
        select provider,job,array_agg(state order by n) outcomes,
            percentile_cont(.95) within group (order by latency) p95
        from numbered where n<=32 group by provider,job
    """, LOCAL_TENANT_ID)
    return {(r['provider'],r['job']): source_rating(r['outcomes'],r['p95']) for r in rows}


async def collection_health(repository,settings,*,limit=50):
    pool=await repository.pool()
    async with pool.acquire() as connection,connection.transaction(isolation='repeatable_read',readonly=True):
        rows=await connection.fetch('''with recursive chains as (
            select dispatch_id as root,dispatch_id as current,state,0 as depth from core.dispatch_tasks
            where tenant_id=$1::uuid and kind like 'market-%' and state='DEAD'
            union all
            select c.root,d.dispatch_id,d.state,c.depth+1 from chains c
            join core.collection_redrives r on r.tenant_id=$1::uuid and r.original_dispatch_id=c.current
            join core.dispatch_tasks d on d.dispatch_id=r.new_dispatch_id and d.tenant_id=$1::uuid where c.depth<32
            ), resolved as (select root,bool_or(state='SUCCEEDED') as recovered,max(depth) as depth from chains group by root)
            select coalesce(d.payload->>'provider_id',d.payload#>>'{bars_query,provider_id}','UNSPECIFIED') as provider_id,
                d.payload->>'kind' as job_kind,count(*) as tasks,
                count(*) filter(where d.state='SUCCEEDED') as succeeded,
                count(*) filter(where d.state in ('PENDING','RUNNING','WAITING')) as active,
                count(*) filter(where d.state='DEAD' and coalesce(r.recovered,false)) as recovered_dead_receipts,
                count(*) filter(where d.state='DEAD' and not coalesce(r.recovered,false) and coalesce(r.depth,0)<32) as unresolved_dead,
                count(*) filter(where d.state='DEAD' and coalesce(r.depth,0)>=32 and not coalesce(r.recovered,false)) as lineage_unknown,
                max(d.completed_at) filter(where d.state='SUCCEEDED') as last_success_at
            from core.dispatch_tasks d left join resolved r on r.root=d.dispatch_id
            where d.tenant_id=$1::uuid and d.kind like 'market-%'
            group by 1,2 order by 1,2''',LOCAL_TENANT_ID)
        ratings = await recent_outcomes(connection)
        attempts=await connection.fetchrow('''select count(*) as deliveries,
            count(*) filter(where a.outcome='SUCCEEDED') as completed,
            count(*) filter(where a.diagnostic->>'deferred'='true') as cooldown_waits,
            count(*) filter(where a.outcome in ('RETRY','DEAD') and coalesce(a.diagnostic->>'deferred','false')<>'true') as failed_deliveries
            from core.dispatch_attempts a join core.dispatch_tasks d using(dispatch_id)
            where d.tenant_id=$1::uuid and d.kind like 'market-%' and a.completed_at>=clock_timestamp()-interval '24 hours' ''',LOCAL_TENANT_ID)
        projections=await connection.fetchrow('''select count(*) filter(where state='PENDING') as pending,
            count(*) filter(where state='READY') as ready,
            coalesce(extract(epoch from clock_timestamp()-min(created_at) filter(where state='PENDING')),0)::float8 as oldest_pending_seconds,
            percentile_cont(.95) within group(order by extract(epoch from published_at-created_at)) filter(where state='READY') as publish_delay_p95_seconds
            from core.analytics_projections where tenant_id=$1::uuid''',LOCAL_TENANT_ID)
        projection_receipts=await connection.fetchrow('''select count(*) filter(where p.state='READY') as recovered,
            count(*) filter(where p.state is distinct from 'READY') as unresolved
            from core.dispatch_tasks d left join core.analytics_projections p on p.projection_id::text=d.aggregate_id and p.tenant_id=d.tenant_id
            where d.tenant_id=$1::uuid and d.kind='projection' and d.state='DEAD' ''',LOCAL_TENANT_ID)
    sources=[dict(row) for row in rows]
    for source in sources:
        source.update(ratings.get((source['provider_id'],source['job_kind']),source_rating([],None)))
        if source['last_success_at']:source['last_success_at']=source['last_success_at'].isoformat()
        terminal=source['succeeded']+source['unresolved_dead']
        source['terminal_task_completion_ratio']=source['succeeded']/terminal if terminal else None
    return {'state':'KNOWN','sources':sources,'attempts_24h':dict(attempts),'projections':dict(projections),
        'projection_failure_receipts':dict(projection_receipts),'freshness':await stored_freshness(settings,limit=limit),
        'scope':'Task delivery outcomes; adapter timestamps do not prove exchange-event time or execution eligibility'}


async def stored_freshness(settings,*,limit):
    if not 1<=limit<=100:raise ValueError('Freshness page bound must be 1..100')
    store=ClickHouseMarketFactStore(settings.clickhouse_url,settings.clickhouse_user,settings.clickhouse_password,
        connect_timeout=1,read_timeout=2,query_retries=0)
    definitions=(('bars','market_data.canonical_bar_revisions_v1','close_time','timeframe','is_closed=1','BAR_CLOSE_TIME'),
        ('trades','market_data.trade_prints_logical_v1','observed_at',"'trade'",'1','PUBLIC_PRINT_TIME'),
        ('quotes','market_data.quote_ticks_logical_v1','observed_at',"'quote'",'1','ADAPTER_OBSERVED_AT'),
        ('order-book','market_data.order_book_l1_snapshots_logical_v1','observed_at',"'book'",'1','ADAPTER_OBSERVED_AT'))
    try:
        client=await store._get_client();items=[];truncated=False;now=datetime.now(timezone.utc)
        for kind,table,clock,frame,predicate,basis in definitions:
            result=await asyncio.to_thread(client.query,f'''select provider_id,instrument_id,{frame} as frame,max({clock}) as latest_at
                from {table} where tenant_id={{tenant:UUID}} and {predicate} group by provider_id,instrument_id,frame
                order by latest_at desc,provider_id,instrument_id limit {{limit:UInt32}} settings max_execution_time=2,max_result_bytes=1048576''',
                parameters={'tenant':LOCAL_TENANT_ID,'limit':limit+1})
            truncated=truncated or len(result.result_rows)>limit
            for provider,instrument,timeframe,latest in result.result_rows[:limit]:
                if latest.tzinfo is None:latest=latest.replace(tzinfo=timezone.utc)
                age=(now-latest).total_seconds();valid=age>=-5
                items.append({'kind':kind,'provider_id':provider,'instrument_id':instrument,'timeframe':timeframe,
                    'as_of':latest.isoformat(),'age_seconds':max(0,age) if valid else None,'clock_state':'KNOWN' if valid else 'CLOCK_AHEAD','time_basis':basis})
        return {'state':'KNOWN','items':items,'truncated':truncated,'limit_per_kind':limit}
    except Exception as error:return {'state':'UNAVAILABLE','items':None,'error_class':type(error).__name__,'truncated':None,'limit_per_kind':limit}
    finally:await store.close()


def collection_metrics(snapshot):
    from prometheus_client import CollectorRegistry,generate_latest
    from prometheus_client.core import GaugeMetricFamily
    class Collector:
        def collect(self):
            known=GaugeMetricFamily('xuntrade_collection_observation_known','Collection observation is available')
            known.add_metric([],int(snapshot.get('state')=='KNOWN'));yield known
            if snapshot.get('state')!='KNOWN':return
            counts=GaugeMetricFamily('xuntrade_collection_tasks','Scoped task outcomes',labels=['provider','job_kind','outcome'])
            for source in snapshot['sources']:
                for state in ('succeeded','active','unresolved_dead','recovered_dead_receipts','lineage_unknown'):
                    counts.add_metric([source['provider_id'],source['job_kind'] or 'UNKNOWN',state],source[state])
            yield counts
            fresh=snapshot['freshness'];known=GaugeMetricFamily('xuntrade_collection_freshness_known','Stored freshness observation is available')
            known.add_metric([],int(fresh['state']=='KNOWN'));yield known
            age=GaugeMetricFamily('xuntrade_market_observation_age_seconds','Age of stored adapter/bar time; not execution eligibility',labels=['provider','instrument','kind','timeframe','time_basis'])
            for item in fresh['items'] or []:
                if item['age_seconds'] is not None:age.add_metric([item[key] for key in ('provider_id','instrument_id','kind','timeframe','time_basis')],item['age_seconds'])
            yield age
            pending=GaugeMetricFamily('xuntrade_projection_pending','Unverified projection manifests')
            pending.add_metric([],snapshot['projections']['pending']);yield pending
            seconds=GaugeMetricFamily('xuntrade_projection_oldest_pending_seconds','Age of oldest unverified projection')
            seconds.add_metric([],snapshot['projections']['oldest_pending_seconds']);yield seconds
    registry=CollectorRegistry();registry.register(Collector());return generate_latest(registry)
