create schema if not exists core;
create schema if not exists market;
create schema if not exists portfolio;
create schema if not exists factor;
create schema if not exists strategy;
create schema if not exists backtest;
create schema if not exists agent;
create schema if not exists trading;

create table if not exists core.tenants (
    tenant_id uuid primary key,
    code text not null unique,
    name text not null,
    state text not null default 'ACTIVE' check (state in ('ACTIVE', 'SUSPENDED', 'ARCHIVED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table if not exists core.principals (
    principal_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    external_subject text not null,
    display_name text not null,
    state text not null default 'ACTIVE' check (state in ('ACTIVE', 'SUSPENDED', 'ARCHIVED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (tenant_id, external_subject)
);

insert into core.tenants (tenant_id, code, name)
values ('00000000-0000-0000-0000-000000000001', 'local', 'Local development')
on conflict (tenant_id) do nothing;

insert into core.principals (principal_id, tenant_id, external_subject, display_name)
values (
    '00000000-0000-0000-0000-000000000002',
    '00000000-0000-0000-0000-000000000001',
    'local',
    'Local user'
)
on conflict (tenant_id, external_subject) do nothing;

create table if not exists core.workspaces (
    workspace_id text primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    owner_principal_id uuid null references core.principals(principal_id),
    name text not null,
    paper_submit_policy text not null default 'require_human_approval'
        check (paper_submit_policy in ('auto_after_precheck', 'require_human_approval')),
    state text not null default 'ACTIVE' check (state in ('ACTIVE', 'ARCHIVED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table if not exists core.artifacts (
    artifact_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    kind text not null,
    uri text not null unique,
    content_type text not null,
    byte_size bigint not null check (byte_size >= 0),
    sha256 char(64) not null,
    schema_fingerprint text null,
    state text not null default 'READY' check (state in ('PENDING', 'READY', 'RETIRED', 'DELETE_PENDING')),
    retention_class text not null,
    retention_until timestamptz null,
    metadata jsonb not null default '{}'::jsonb,
    created_at timestamptz not null default now(),
    unique (tenant_id, sha256)
);

create table if not exists core.idempotency_keys (
    tenant_id uuid not null references core.tenants(tenant_id),
    scope text not null,
    idempotency_key text not null,
    request_hash char(64) not null,
    resource_type text not null,
    resource_id text not null,
    expires_at timestamptz not null,
    created_at timestamptz not null default now(),
    primary key (tenant_id, scope, idempotency_key)
);

create table if not exists core.outbox_events (
    event_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    aggregate_type text not null,
    aggregate_id text not null,
    event_type text not null,
    schema_version integer not null check (schema_version > 0),
    correlation_id uuid null,
    causation_id uuid null,
    dedup_key text not null,
    payload jsonb not null,
    publish_status text not null default 'PENDING'
        check (publish_status in ('PENDING', 'LEASED', 'PUBLISHED', 'FAILED')),
    retry_count integer not null default 0 check (retry_count >= 0),
    next_attempt_at timestamptz not null default now(),
    lease_until timestamptz null,
    published_at timestamptz null,
    created_at timestamptz not null default now(),
    unique (tenant_id, aggregate_type, aggregate_id, event_type, dedup_key)
);

create index if not exists idx_core_outbox_pending
    on core.outbox_events (publish_status, next_attempt_at, created_at)
    where publish_status in ('PENDING', 'FAILED');

create table if not exists core.audit_events (
    audit_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    actor_principal_id uuid null references core.principals(principal_id),
    aggregate_type text not null,
    aggregate_id text not null,
    event_type text not null,
    before_hash char(64) null,
    after_hash char(64) null,
    correlation_id uuid null,
    payload jsonb not null default '{}'::jsonb,
    occurred_at timestamptz not null default now()
);

create index if not exists idx_core_audit_aggregate
    on core.audit_events (tenant_id, aggregate_type, aggregate_id, occurred_at desc);

create table if not exists core.retention_policies (
    policy_id uuid primary key,
    tenant_id uuid null references core.tenants(tenant_id),
    data_class text not null,
    provider_id text null,
    retention_days integer not null check (retention_days > 0),
    legal_basis text not null,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    created_at timestamptz not null default now(),
    check (effective_to is null or effective_to > effective_from)
);

create or replace view core.current_workspace_compat as
select workspace_id, tenant_id::text as tenant_id, paper_submit_policy, created_at, updated_at
from core.workspaces;
