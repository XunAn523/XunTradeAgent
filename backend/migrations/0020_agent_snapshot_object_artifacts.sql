create table if not exists agent.input_snapshot_artifacts (
    snapshot_id text primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    artifact_id uuid not null references core.artifacts(artifact_id),
    snapshot_hash char(64) not null,
    content_sha256 char(64) not null,
    created_at timestamptz not null default now()
);

create index if not exists idx_agent_input_snapshot_artifacts_artifact
    on agent.input_snapshot_artifacts (artifact_id);
