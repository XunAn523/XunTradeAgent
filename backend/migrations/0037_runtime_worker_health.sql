create table if not exists core.worker_heartbeats (
    tenant_id uuid not null references core.tenants(tenant_id),
    component text not null check(component in ('outbox-publisher','paper-matching','consumer-replay','factor-mining','versioned-backtest')),
    scope_name text not null default '',
    worker_id text not null,
    state text not null check(state in ('STARTING','READY','DEGRADED','STOPPED')),
    error_class text null,
    started_at timestamptz not null default clock_timestamp(),
    heartbeat_at timestamptz not null default clock_timestamp(),
    primary key(tenant_id,component,scope_name,worker_id)
);
create index if not exists idx_worker_component_freshness on core.worker_heartbeats(tenant_id,component,scope_name,heartbeat_at desc);
create index if not exists idx_outbox_pending_observation on core.outbox_events(tenant_id,publish_status,created_at)
    where publish_status<>'PUBLISHED';
create index if not exists idx_outbox_last_published on core.outbox_events(tenant_id,published_at desc)
    where publish_status='PUBLISHED';
create index if not exists idx_consumer_last_effect on core.consumer_market_effects(tenant_id,consumer_name,processed_at desc);
