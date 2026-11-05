-- Separate immutable v2 reports from historical MVP backtests. No report is recalculated.
create table if not exists trading.versioned_backtest_runs (
    run_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    request_hash text not null,
    request_json jsonb not null,
    state text not null check (state in ('QUEUED','RUNNING','SUCCEEDED','FAILED','CANCELLED','BUDGET_EXHAUSTED')),
    cancel_requested boolean not null default false,
    attempt_count integer not null default 0 check (attempt_count between 0 and 3),
    lease_token uuid,
    lease_owner text,
    lease_until timestamptz,
    result_json jsonb,
    result_hash text,
    error_reason text,
    created_at timestamptz not null default clock_timestamp(),
    finished_at timestamptz,
    unique (tenant_id,idempotency_key),
    check ((result_json is not null) = (state = 'SUCCEEDED'))
);
create index if not exists versioned_backtests_ready on trading.versioned_backtest_runs(tenant_id,state,created_at);
create table if not exists trading.versioned_backtest_attempts (
    run_id uuid not null references trading.versioned_backtest_runs(run_id),
    attempt integer not null,
    lease_token uuid not null unique,
    worker_id text not null,
    state text not null,
    reason text,
    maximum_rss_bytes bigint,
    elapsed_ms bigint,
    started_at timestamptz not null default clock_timestamp(),
    finished_at timestamptz,
    primary key(run_id,attempt)
);
