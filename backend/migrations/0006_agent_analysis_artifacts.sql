-- Durable Agent inputs and append-only analysis artifacts.
--
-- OHLCV remains owned by the data platform in production.  These records are a
-- compact, immutable evidence copy for a specific Agent decision, so a run can
-- be replayed after process restart or provider cache eviction.

create table if not exists agent_snapshot_artifacts (
    snapshot_id text primary key,
    snapshot_hash text not null,
    provider_id text not null,
    source_profile text not null,
    replayability text not null,
    metadata jsonb not null,
    bars jsonb not null,
    content_sha256 text not null,
    created_at timestamptz not null default now(),
    unique (snapshot_hash, provider_id)
);

create index if not exists idx_agent_snapshot_artifacts_created
    on agent_snapshot_artifacts (created_at desc);

create table if not exists agent_run_artifacts (
    artifact_id text primary key,
    run_id text not null references analysis_runs(run_id) on delete cascade,
    stage text not null check (stage in ('input', 'stage1', 'stage2', 'validation', 'incremental')),
    artifact_kind text not null,
    payload jsonb not null,
    created_at timestamptz not null default now()
);

create index if not exists idx_agent_run_artifacts_run_created
    on agent_run_artifacts (run_id, created_at);
