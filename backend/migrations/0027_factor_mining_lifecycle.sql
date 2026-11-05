-- Extend existing factor identities/revisions without upgrading legacy claims.
alter table factor.factor_definitions add column if not exists engine_id text not null default 'legacy';
alter table factor.factor_definitions add column if not exists evaluator_version text not null default 'legacy';
alter table factor.factor_definitions add column if not exists feature_hash char(64) null;
alter table factor.factor_definitions add column if not exists operator_hash char(64) null;
alter table factor.factor_revisions add column if not exists execution_definition jsonb null;
alter table factor.factor_revisions add column if not exists mapping_json jsonb null;
alter table factor.factor_revisions add column if not exists validation_origin text not null default 'LEGACY';
alter table factor.factor_validation_reports add column if not exists protocol_version text not null default 'legacy';
alter table factor.factor_validation_reports add column if not exists report_scope text not null default 'LEGACY';
alter table factor.factor_validation_reports add column if not exists selection_hash char(64) null;
alter table factor.factor_validation_reports add column if not exists trial_count integer null check (trial_count >= 0);
alter table factor.factor_publications add column if not exists validation_id uuid null
    references factor.factor_validation_reports(validation_id);

create table if not exists factor.mining_runs (
    run_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    request_hash char(64) not null,
    request_json jsonb not null,
    reference_manifest jsonb not null default '[]'::jsonb,
    registry_manifest jsonb not null,
    dataset_snapshot_id uuid null references market.dataset_snapshots(snapshot_id),
    state text not null default 'PENDING' check (state in (
        'PENDING','WAITING_FOR_DATA','RUNNING','VALIDATING','SUCCEEDED','FAILED','CANCELLED','BUDGET_EXHAUSTED')),
    stage text not null default 'PREPARING' check (stage in (
        'PREPARING','SEARCHING','FREEZING','VALIDATING','FINALIZING','COMPLETE')),
    cancel_requested boolean not null default false,
    attempt_count integer not null default 0 check (attempt_count >= 0),
    trial_count integer not null default 0 check (trial_count >= 0),
    lease_owner text null,
    lease_token uuid null,
    lease_until timestamptz null,
    heartbeat_at timestamptz null,
    next_attempt_at timestamptz not null default now(),
    checkpoint_artifact_id uuid null references core.artifacts(artifact_id),
    checkpoint_hash char(64) null,
    result_artifact_id uuid null references core.artifacts(artifact_id),
    summary_json jsonb not null default '{}'::jsonb,
    error_json jsonb null,
    compute_started_at timestamptz null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    completed_at timestamptz null,
    unique (tenant_id,idempotency_key)
);
create index if not exists idx_mining_run_claim on factor.mining_runs (tenant_id,state,next_attempt_at,lease_until);

create table if not exists factor.mining_run_attempts (
    run_id uuid not null references factor.mining_runs(run_id),
    attempt integer not null check (attempt > 0),
    lease_token uuid not null,
    worker_id text not null,
    state text not null check (state in ('RUNNING','SUCCEEDED','FAILED','CANCELLED','BUDGET_EXHAUSTED','LOST','WAITING_FOR_DATA')),
    started_at timestamptz not null default now(),
    heartbeat_at timestamptz not null default now(),
    completed_at timestamptz null,
    maximum_rss_bytes bigint not null default 0,
    elapsed_ms bigint not null default 0,
    error_json jsonb null,
    primary key (run_id,attempt),
    unique (lease_token)
);

create table if not exists factor.mining_run_events (
    event_sequence bigserial primary key,
    run_id uuid not null references factor.mining_runs(run_id),
    attempt integer null,
    event_type text not null,
    payload jsonb not null,
    created_at timestamptz not null default now()
);
create index if not exists idx_mining_run_event_cursor on factor.mining_run_events (run_id,event_sequence);

create table if not exists factor.mining_trials (
    run_id uuid not null references factor.mining_runs(run_id),
    sequence integer not null check (sequence > 0),
    attempt integer not null,
    formula_hash char(64) null,
    execution_definition jsonb null,
    status text not null,
    summary_json jsonb not null,
    values_artifact_id uuid null references core.artifacts(artifact_id),
    selection_artifact_id uuid null references core.artifacts(artifact_id),
    factor_id uuid null,
    factor_revision integer null,
    validation_id uuid null references factor.factor_validation_reports(validation_id),
    created_at timestamptz not null default now(),
    primary key (run_id,sequence),
    foreign key (run_id,attempt) references factor.mining_run_attempts(run_id,attempt),
    foreign key (factor_id,factor_revision) references factor.factor_revisions(factor_id,revision)
);

create table if not exists factor.holdout_accesses (
    access_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    run_id uuid not null references factor.mining_runs(run_id),
    research_series_id text not null,
    instrument_id text not null,
    timeframe text not null,
    start_at timestamptz not null,
    end_at timestamptz not null,
    selection_hash char(64) not null,
    state text not null check (state in ('GRANTED','READ','DENIED')),
    prior_seen boolean not null,
    created_at timestamptz not null default now(),
    unique (run_id,selection_hash),
    check (end_at > start_at)
);
create index if not exists idx_holdout_seen_ranges on factor.holdout_accesses (tenant_id,instrument_id,timeframe,start_at,end_at);
