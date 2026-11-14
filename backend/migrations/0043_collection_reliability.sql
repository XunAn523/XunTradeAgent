alter table core.dispatch_tasks add column last_error_detail jsonb;
create table core.dispatch_attempts (
    dispatch_id uuid not null references core.dispatch_tasks(dispatch_id),
    delivery_count integer not null, generation integer not null,
    outcome text not null check(outcome in ('SUCCEEDED','WAITING','RETRY','DEAD')),
    diagnostic jsonb, eligible_at timestamptz not null, completed_at timestamptz not null default clock_timestamp(),
    primary key(dispatch_id,delivery_count)
);
create table core.collection_redrives (
    redrive_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    original_dispatch_id uuid not null references core.dispatch_tasks(dispatch_id),
    new_dispatch_id uuid not null references core.dispatch_tasks(dispatch_id),
    idempotency_key text not null, request_hash text not null, reason text not null,
    created_at timestamptz not null default clock_timestamp(),
    unique(tenant_id,idempotency_key), unique(tenant_id,original_dispatch_id)
);
create index dispatch_collection_history on core.dispatch_tasks(tenant_id,kind,state,created_at desc,dispatch_id desc);
