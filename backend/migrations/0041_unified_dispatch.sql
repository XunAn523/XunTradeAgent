create table core.dispatch_tasks (
    dispatch_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    kind text not null,
    aggregate_id text not null,
    idempotency_key text not null,
    request_hash text not null,
    payload jsonb not null,
    state text not null default 'PENDING' check (state in ('PENDING','RUNNING','WAITING','SUCCEEDED','DEAD')),
    delivery_count integer not null default 0,
    failure_count integer not null default 0,
    lease_token uuid,
    lease_owner text,
    lease_until timestamptz,
    next_delivery_at timestamptz not null default now(),
    eligible_at timestamptz not null default now(),
    generation integer not null default 0,
    last_error text,
    created_at timestamptz not null default now(),
    completed_at timestamptz,
    unique(tenant_id,kind,idempotency_key)
);
create index dispatch_due on core.dispatch_tasks(next_delivery_at) where state in ('PENDING','RUNNING','WAITING');

create table core.dispatch_rejections (
    topic text not null, kafka_partition integer not null, kafka_offset bigint not null,
    value_sha text not null, reason text not null, created_at timestamptz not null default now(),
    primary key(topic,kafka_partition,kafka_offset,value_sha)
);

-- Components remain an explicit schema contract, including the new independently owned workers.
alter table core.worker_heartbeats drop constraint if exists worker_heartbeats_component_check;
alter table core.worker_heartbeats add constraint worker_heartbeats_component_check check
    (component in ('outbox-publisher','paper-matching','consumer-replay','factor-mining','versioned-backtest',
                  'market-collector','agent-analysis','analytics-projection','dispatch-recovery'));
