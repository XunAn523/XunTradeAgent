create table core.analytics_projections (
    projection_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    kind text not null,
    aggregate_id text not null,
    source_identity text not null,
    source_ref jsonb not null,
    artifact_id uuid references core.artifacts(artifact_id),
    body_hash text,
    state text not null default 'PENDING' check(state in ('PENDING','READY')),
    series_counts jsonb,
    created_at timestamptz not null default now(),
    published_at timestamptz,
    unique(tenant_id,kind,aggregate_id,source_identity)
);
alter table trading.versioned_backtest_runs add column series_projection_id uuid references core.analytics_projections(projection_id);

create table core.analytics_migration_batches (
    batch_id uuid primary key, source_kind text not null, cutoff timestamptz not null,
    cursor_before text, cursor_after text, row_count integer not null,
    projection_ids uuid[] not null, created_at timestamptz not null default now()
);
