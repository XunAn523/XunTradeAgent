create table if not exists core.artifact_links (
    tenant_id uuid not null references core.tenants(tenant_id),
    aggregate_type text not null,
    aggregate_id text not null,
    role text not null,
    artifact_id uuid not null references core.artifacts(artifact_id),
    created_at timestamptz not null default now(),
    primary key (tenant_id, aggregate_type, aggregate_id, role),
    unique (tenant_id, aggregate_type, aggregate_id, artifact_id)
);

create index if not exists idx_core_artifact_links_artifact
    on core.artifact_links (artifact_id);
