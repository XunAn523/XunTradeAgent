create table if not exists agent.model_provider_configs (
    model_provider_id text primary key,
    display_name text not null,
    provider_kind text not null,
    base_url text null,
    secret_ref text null,
    capabilities jsonb not null default '{}'::jsonb,
    state text not null default 'ENABLED' check (state in ('ENABLED', 'DISABLED', 'DEPRECATED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table if not exists agent.threads (
    thread_id text primary key,
    workspace_id text not null references core.workspaces(workspace_id) on delete cascade,
    tenant_id uuid not null references core.tenants(tenant_id),
    created_at timestamptz not null default now()
);

insert into core.workspaces (workspace_id, tenant_id, owner_principal_id, name, paper_submit_policy, created_at, updated_at)
select workspace_id,
       '00000000-0000-0000-0000-000000000001'::uuid,
       '00000000-0000-0000-0000-000000000002'::uuid,
       workspace_id,
       paper_submit_policy,
       created_at,
       updated_at
from public.workspaces
on conflict (workspace_id) do nothing;

insert into agent.threads (thread_id, workspace_id, tenant_id, created_at)
select thread_id, workspace_id, '00000000-0000-0000-0000-000000000001'::uuid, created_at
from public.threads
on conflict (thread_id) do nothing;

create table if not exists agent.analysis_runs (
    run_id text primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    workspace_id text not null references core.workspaces(workspace_id),
    thread_id text null references agent.threads(thread_id),
    mode text not null check (mode in ('research', 'paper')),
    state text not null,
    objective text not null,
    idempotency_key text not null,
    correlation_id text not null,
    parent_run_id text null references agent.analysis_runs(run_id),
    model_provider_id text not null references agent.model_provider_configs(model_provider_id),
    source_profile text not null,
    replayability text not null,
    dataset_snapshot_id uuid null references market.dataset_snapshots(snapshot_id),
    input_artifact_id uuid null references core.artifacts(artifact_id),
    diagnosis jsonb null,
    decision jsonb null,
    signal jsonb null,
    error jsonb null,
    created_at timestamptz not null,
    updated_at timestamptz not null,
    unique (workspace_id, idempotency_key)
);

insert into agent.model_provider_configs (model_provider_id, display_name, provider_kind, capabilities)
values ('deterministic', 'Deterministic baseline', 'deterministic', '{"streaming": false, "tool_loop": true}'::jsonb)
on conflict (model_provider_id) do nothing;

insert into agent.model_provider_configs (model_provider_id, display_name, provider_kind, capabilities)
select distinct model_provider_id, model_provider_id, 'legacy', '{}'::jsonb
from public.analysis_runs
where model_provider_id <> 'deterministic'
on conflict (model_provider_id) do nothing;

insert into agent.analysis_runs (
    run_id, tenant_id, workspace_id, thread_id, mode, state, objective,
    idempotency_key, correlation_id, parent_run_id, model_provider_id,
    source_profile, replayability, diagnosis, decision, signal, error, created_at, updated_at
)
select run_id,
       '00000000-0000-0000-0000-000000000001'::uuid,
       workspace_id, thread_id, mode, state, objective,
       idempotency_key, correlation_id, parent_run_id,
       model_provider_id,
       source_profile, replayability, diagnosis, decision, signal, error, created_at, updated_at
from public.analysis_runs
on conflict (run_id) do nothing;

create index if not exists idx_agent_analysis_runs_workspace_created
    on agent.analysis_runs (workspace_id, created_at desc);

create table if not exists agent.analysis_run_events (
    run_id text not null references agent.analysis_runs(run_id) on delete cascade,
    sequence bigint not null check (sequence > 0),
    event_id text not null unique,
    event_type text not null,
    correlation_id text not null,
    payload jsonb not null default '{}'::jsonb,
    occurred_at timestamptz not null,
    primary key (run_id, sequence)
);

insert into agent.analysis_run_events (run_id, sequence, event_id, event_type, correlation_id, payload, occurred_at)
select run_id, sequence, event_id, event_type, correlation_id, payload, timestamp
from public.agent_run_events
on conflict (run_id, sequence) do nothing;

create table if not exists agent.messages (
    message_id text primary key,
    run_id text not null references agent.analysis_runs(run_id) on delete cascade,
    role text not null check (role in ('user', 'agent', 'system')),
    content text not null,
    created_at timestamptz not null default now()
);

insert into agent.messages (message_id, run_id, role, content, created_at)
select message_id, run_id, role, content, created_at
from public.agent_messages
on conflict (message_id) do nothing;

create table if not exists agent.tool_invocations (
    invocation_id text primary key,
    run_id text not null references agent.analysis_runs(run_id) on delete cascade,
    tool_name text not null,
    status text not null,
    input_summary jsonb not null default '{}'::jsonb,
    output_summary jsonb null,
    evidence_artifact_id uuid null references core.artifacts(artifact_id),
    error_code text null,
    duration_ms integer null,
    created_at timestamptz not null default now(),
    completed_at timestamptz null
);

insert into agent.tool_invocations (
    invocation_id, run_id, tool_name, status, input_summary, output_summary, error_code,
    duration_ms, created_at, completed_at
)
select invocation_id, run_id, tool_name, status, input_summary, output_summary, error_code,
       duration_ms, created_at, completed_at
from public.tool_invocations
on conflict (invocation_id) do nothing;

create table if not exists agent.decision_records (
    run_id text not null references agent.analysis_runs(run_id) on delete cascade,
    stage text not null check (stage in ('stage1', 'stage2')),
    payload jsonb not null,
    visible_trace_hash text null,
    evidence_artifact_id uuid null references core.artifacts(artifact_id),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    primary key (run_id, stage)
);

insert into agent.decision_records (run_id, stage, payload, visible_trace_hash, created_at, updated_at)
select run_id, stage, payload, decision_trace_hash, created_at, updated_at
from public.decision_records
on conflict (run_id, stage) do nothing;

create table if not exists agent.trade_signal_drafts (
    signal_id text primary key,
    run_id text not null references agent.analysis_runs(run_id) on delete cascade,
    instrument_id text not null references market.instruments(instrument_id),
    status text not null,
    protection_mode text not null,
    stop_loss_price numeric null,
    take_profit_price numeric null,
    payload jsonb not null,
    created_at timestamptz not null default now()
);

insert into agent.trade_signal_drafts (
    signal_id, run_id, instrument_id, status, protection_mode, stop_loss_price, payload, created_at
)
select signal_id, run_id, instrument_id, status, protection_mode, stop_loss_price, payload, created_at
from public.trade_signals
on conflict (signal_id) do nothing;

create table if not exists agent.run_artifact_references (
    run_id text not null references agent.analysis_runs(run_id) on delete cascade,
    stage text not null,
    artifact_kind text not null,
    artifact_id uuid null references core.artifacts(artifact_id),
    legacy_payload jsonb null,
    created_at timestamptz not null default now(),
    primary key (run_id, stage, artifact_kind, created_at)
);

insert into agent.run_artifact_references (run_id, stage, artifact_kind, legacy_payload, created_at)
select run_id, stage, artifact_kind, payload, created_at
from public.agent_run_artifacts;
