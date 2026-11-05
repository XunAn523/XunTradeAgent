create table if not exists core.consumer_deliveries (
    delivery_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    consumer_name text not null,
    topic text not null,
    kafka_partition integer not null check (kafka_partition>=0),
    kafka_offset bigint not null check (kafka_offset>=0),
    raw_sha char(64) not null,
    raw_value bytea not null,
    raw_size integer not null check (raw_size>=0),
    raw_truncated boolean not null,
    event_id uuid null,
    event_hash char(64) null,
    scope_hash char(64) null,
    reference_hash char(64) null,
    reference_json jsonb null,
    state text not null default 'RECEIVED' check (state in ('RECEIVED','WAITING_FOR_DATA','SUCCEEDED','QUARANTINED')),
    reason text null,
    failure_reason text null,
    attempt_count integer not null default 1 check (attempt_count>0),
    retry_attempt_count integer not null default 1 check (retry_attempt_count>=0),
    receive_count integer not null default 1 check (receive_count>0),
    result_json jsonb not null default '{}'::jsonb,
    first_seen_at timestamptz not null default now(),
    retry_started_at timestamptz not null default now(),
    last_seen_at timestamptz not null default now(),
    completed_at timestamptz null,
    unique(tenant_id,consumer_name,topic,kafka_partition,kafka_offset,raw_sha)
);
create index if not exists idx_consumer_delivery_state on core.consumer_deliveries(tenant_id,consumer_name,state,first_seen_at);

create table if not exists core.consumer_event_identities (
    tenant_id uuid not null references core.tenants(tenant_id),
    consumer_name text not null,
    event_id uuid not null,
    event_hash char(64) not null,
    scope_hash char(64) not null,
    first_delivery_id uuid not null references core.consumer_deliveries(delivery_id),
    primary key(tenant_id,consumer_name,event_id)
);

create table if not exists core.consumer_market_effects (
    tenant_id uuid not null references core.tenants(tenant_id),
    consumer_name text not null,
    scope_hash char(64) not null,
    reference_hash char(64) not null,
    first_revision integer not null check (first_revision>0),
    first_event_id uuid not null,
    first_delivery_id uuid not null references core.consumer_deliveries(delivery_id),
    result_json jsonb not null,
    processed_at timestamptz not null default now(),
    primary key(tenant_id,consumer_name,scope_hash)
);
