"""Scoped operational summaries; original payloads and connection strings stay private."""
import asyncio

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID


class RuntimeStatusRepository:
    def __init__(self,database_url,consumer_name):
        self.database_url,self.consumer_name=database_url,consumer_name
        self._pool=None
        self._guard=asyncio.Lock()

    async def pool(self):
        if self._pool is None:
            async with self._guard:
                if self._pool is None:
                    import asyncpg
                    self._pool=await asyncpg.create_pool(self.database_url,min_size=1,max_size=3,timeout=1,command_timeout=1,
                        server_settings={'statement_timeout':'1000','idle_in_transaction_session_timeout':'3000'})
        return self._pool

    async def snapshot(self):
        async with (await self.pool()).acquire() as connection:
            now=await connection.fetchval('select clock_timestamp()')
            outbox=await connection.fetchrow("""select count(*) filter(where publish_status='PENDING') as pending,
                count(*) filter(where publish_status='FAILED') as retrying,count(*) filter(where publish_status='DEAD') as dead,
                count(*) filter(where publish_status='LEASED') as leased,
                count(*) filter(where publish_status='LEASED' and (lease_until is null or lease_until<=clock_timestamp())) as expired_leases,
                extract(epoch from clock_timestamp()-min(created_at) filter(where publish_status in ('PENDING','FAILED','LEASED')))::float8 as oldest_pending_seconds
                from core.outbox_events where tenant_id=$1::uuid and publish_status<>'PUBLISHED'""",LOCAL_TENANT_ID)
            last_published=await connection.fetchval("select published_at from core.outbox_events where tenant_id=$1::uuid and publish_status='PUBLISHED' order by published_at desc limit 1",LOCAL_TENANT_ID)
            consumption=await connection.fetchrow("""select count(*) filter(where d.state='RECEIVED') as received,
                count(*) filter(where d.state='WAITING_FOR_DATA') as waiting,
                count(*) filter(where d.state='QUARANTINED' and d.replay_generation=0 and not exists(
                    select 1 from core.consumer_market_effects e where e.tenant_id=d.tenant_id and e.consumer_name=d.consumer_name
                    and e.scope_hash=d.scope_hash and e.reference_hash=d.reference_hash)) as unresolved_quarantine,
                extract(epoch from clock_timestamp()-min(d.retry_started_at) filter(where d.state='WAITING_FOR_DATA'))::float8 as oldest_wait_seconds
                from core.consumer_deliveries d where d.tenant_id=$1::uuid and d.consumer_name=$2 and d.state<>'SUCCEEDED'""",LOCAL_TENANT_ID,self.consumer_name)
            last_effect=await connection.fetchval('select processed_at from core.consumer_market_effects where tenant_id=$1::uuid and consumer_name=$2 order by processed_at desc limit 1',LOCAL_TENANT_ID,self.consumer_name)
            signals=await connection.fetchrow("""select count(*) as decisions_24h,
                count(*) filter(where state='SUCCEEDED') as succeeded_24h,count(*) filter(where state='UNAVAILABLE') as unavailable_24h,
                count(*) filter(where state='BLOCKED') as blocked_24h,count(*) filter(where state='FAILED') as failed_24h,
                count(*) filter(where order_id is not null) as routed_orders_24h,max(processed_at) as last_decision_at
                from strategy.paper_signal_runs where tenant_id=$1::uuid and processed_at>=clock_timestamp()-interval '24 hours'""",LOCAL_TENANT_ID)
            fill_latency=await connection.fetchrow("""select count(*) as measured_fills,
                percentile_cont(.95) within group(order by greatest(0,extract(epoch from recorded_at-bar_close_time)))::float8 as fill_latency_p95_seconds
                from (select recorded_at,bar_close_time from trading.paper_fill_observations where tenant_id=$1::uuid order by recorded_at desc limit 1000) recent""",LOCAL_TENANT_ID)
            consumer_latency=await connection.fetchval("""select percentile_cont(.95) within group(order by latency)::float8 from (
                select case when pg_input_is_valid(result_json#>>'{bar,close_time}','timestamp with time zone') then
                    greatest(0,extract(epoch from processed_at-(result_json#>>'{bar,close_time}')::timestamptz)) end as latency
                from core.consumer_market_effects where tenant_id=$1::uuid and consumer_name=$2 order by processed_at desc limit 1000) recent""",LOCAL_TENANT_ID,self.consumer_name)
            replays=await connection.fetchrow("""select count(*) filter(where state='QUEUED') as queued,
                count(*) filter(where state='RUNNING') as running,count(*) filter(where state='FAILED') as failed,
                count(*) filter(where state='QUARANTINED') as quarantined,
                count(*) filter(where state='RUNNING' and lease_until<=clock_timestamp()) as expired_leases
                from core.consumer_replay_requests where tenant_id=$1::uuid and consumer_name=$2""",LOCAL_TENANT_ID,self.consumer_name)
            workers=await connection.fetch("""select component,scope_name,max(heartbeat_at) as last_seen_at,
                count(*) filter(where state='READY' and heartbeat_at>clock_timestamp()-interval '20 seconds') as fresh_ready,
                count(*) filter(where state='READY' and heartbeat_at>clock_timestamp()-interval '20 seconds'
                    and capabilities_json->'paper_strategy_routing'='true'::jsonb) as fresh_routing_ready,
                count(*) filter(where state='READY' and heartbeat_at>clock_timestamp()-interval '20 seconds'
                    and capabilities_json->'workflow_bundle_routing'='true'::jsonb) as fresh_bundle_routing_ready,
                count(*) filter(where state='READY' and heartbeat_at>clock_timestamp()-interval '20 seconds'
                    and capabilities_json->'data_range_delivery'='true'::jsonb) as fresh_range_delivery_ready,
                count(*) filter(where state='READY' and heartbeat_at>clock_timestamp()-interval '20 seconds'
                    and capabilities_json->'data_range_windows'='true'::jsonb) as fresh_range_windows_ready,
                count(*) filter(where heartbeat_at>clock_timestamp()-interval '20 seconds' and state='READY'
                    and capabilities_json->'pa_order_lifecycle'='true'::jsonb) as fresh_pa_lifecycle_ready,
                count(*) filter(where heartbeat_at>clock_timestamp()-interval '20 seconds' and state='READY'
                    and capabilities_json->'pa_management'='true'::jsonb) as fresh_pa_management_ready,
                count(*) filter(where heartbeat_at>clock_timestamp()-interval '20 seconds') as fresh_instances,
                (array_agg(state order by heartbeat_at desc))[1] as latest_state,
                (array_agg(error_class order by heartbeat_at desc))[1] as error_class
                from core.worker_heartbeats where tenant_id=$1::uuid group by component,scope_name""",LOCAL_TENANT_ID)
        return {'checked_at':now.isoformat(),'outbox':{**dict(outbox),'oldest_pending_seconds':outbox['oldest_pending_seconds'] or 0,
                    'last_published_at':last_published.isoformat() if last_published else None},
                'consumption':{**dict(consumption),'oldest_wait_seconds':consumption['oldest_wait_seconds'] or 0,
                    'last_processed_at':last_effect.isoformat() if last_effect else None,'processing_latency_p95_seconds':consumer_latency},'replays':dict(replays),
                'strategies':{**dict(signals),'last_decision_at':signals['last_decision_at'].isoformat() if signals['last_decision_at'] else None,**dict(fill_latency)},
                'workers':[{**dict(row),'last_seen_at':row['last_seen_at'].isoformat(),
                    'age_seconds':max(0,(now-row['last_seen_at']).total_seconds())} for row in workers]}

    async def dispatch_snapshot(self):
        rows=await (await self.pool()).fetch('''select kind,state,count(*) as tasks,
            coalesce(extract(epoch from clock_timestamp()-min(created_at) filter(where state not in ('SUCCEEDED','DEAD'))),0)::float8 as oldest_seconds
            from core.dispatch_tasks where tenant_id=$1::uuid group by kind,state order by kind,state''',LOCAL_TENANT_ID)
        return [dict(row) for row in rows]

    async def close(self):
        if self._pool is not None:
            try:
                await asyncio.wait_for(self._pool.close(),timeout=3)
            except TimeoutError:
                self._pool.terminate()
