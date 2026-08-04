-- Agent research history and event replay.  Market OHLCV is intentionally absent.

create table if not exists workspaces (
    workspace_id text primary key,
    tenant_id text not null default 'default',
    paper_submit_policy text not null default 'require_human_approval',
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    check (paper_submit_policy in ('auto_after_precheck', 'require_human_approval'))
);

create table if not exists threads (
    thread_id text primary key,
    workspace_id text not null references workspaces(workspace_id) on delete cascade,
    created_at timestamptz not null default now()
);

create table if not exists analysis_runs (
    run_id text primary key,
    workspace_id text not null references workspaces(workspace_id),
    thread_id text null references threads(thread_id),
    mode text not null check (mode in ('research', 'paper')),
    state text not null,
    objective text not null,
    idempotency_key text not null,
    correlation_id text not null,
    parent_run_id text null references analysis_runs(run_id),
    source_profile text not null,
    replayability text not null,
    snapshot jsonb not null,
    diagnosis jsonb null,
    decision jsonb null,
    signal jsonb null,
    error jsonb null,
    created_at timestamptz not null,
    updated_at timestamptz not null,
    unique (workspace_id, idempotency_key)
);

create index if not exists idx_analysis_runs_workspace_created
    on analysis_runs (workspace_id, created_at desc);

create table if not exists agent_messages (
    message_id text primary key,
    run_id text not null references analysis_runs(run_id) on delete cascade,
    role text not null check (role in ('user', 'agent', 'system')),
    content text not null,
    created_at timestamptz not null default now()
);

create table if not exists tool_invocations (
    invocation_id text primary key,
    run_id text not null references analysis_runs(run_id) on delete cascade,
    tool_name text not null,
    status text not null,
    input_summary jsonb not null default '{}'::jsonb,
    output_summary jsonb null,
    error_code text null,
    duration_ms integer null,
    created_at timestamptz not null default now(),
    completed_at timestamptz null
);

create table if not exists decision_records (
    run_id text not null references analysis_runs(run_id) on delete cascade,
    stage text not null check (stage in ('stage1', 'stage2')),
    payload jsonb not null,
    decision_trace_hash text null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    primary key (run_id, stage)
);

create table if not exists trade_signals (
    signal_id text primary key,
    run_id text not null references analysis_runs(run_id) on delete cascade,
    instrument_id text not null,
    status text not null,
    protection_mode text not null check (protection_mode in ('PRICE', 'NO_STOP')),
    stop_loss_price numeric null,
    payload jsonb not null,
    created_at timestamptz not null
);

create index if not exists idx_trade_signals_run on trade_signals (run_id, created_at desc);

create table if not exists agent_run_events (
    event_id text primary key,
    run_id text not null references analysis_runs(run_id) on delete cascade,
    sequence bigint not null,
    timestamp timestamptz not null,
    event_type text not null,
    correlation_id text not null,
    payload jsonb not null default '{}'::jsonb,
    unique (run_id, sequence)
);

create index if not exists idx_agent_run_events_replay
    on agent_run_events (run_id, sequence);

create table if not exists audit_events (
    audit_id text primary key,
    tenant_id text not null default 'default',
    aggregate_type text not null,
    aggregate_id text not null,
    event_type text not null,
    payload jsonb not null default '{}'::jsonb,
    occurred_at timestamptz not null default now()
);

create table if not exists outbox_events (
    outbox_id text primary key,
    tenant_id text not null default 'default',
    aggregate_type text not null,
    aggregate_id text not null,
    event_type text not null,
    event_dedup_key text not null,
    payload jsonb not null,
    publish_status text not null default 'pending',
    retry_count integer not null default 0,
    next_attempt_at timestamptz null,
    lease_until timestamptz null,
    created_at timestamptz not null default now(),
    unique (tenant_id, aggregate_type, aggregate_id, event_type, event_dedup_key)
);
