create table pa.reconciliations (
    reconciliation_id uuid primary key,
    run_id uuid not null references pa.runs(run_id),
    cause_key text not null,
    body jsonb not null,
    body_hash char(64) not null,
    projection_id uuid not null references core.analytics_projections(projection_id),
    created_at timestamptz not null default clock_timestamp(),
    unique(run_id,cause_key)
);
create trigger pa_reconciliation_retained before update or delete on pa.reconciliations for each row execute function workflow.retain_research_result();
create table pa.controls (
    request_id uuid not null references pa.data_requests(request_id),
    idempotency_key text not null,
    action text not null check(action in ('PAUSE','RESUME','CANCEL')),
    previous_state text not null,
    result jsonb not null,
    created_at timestamptz not null default clock_timestamp(),
    primary key(request_id,idempotency_key)
);
create trigger pa_controls_retained before update or delete on pa.controls for each row execute function workflow.retain_research_result();
