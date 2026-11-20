create schema pa;
create table pa.account_bindings (
    account_id uuid primary key references trading.accounts(account_id),
    tenant_id uuid not null references core.tenants(tenant_id),
    instrument_id text not null references market.instruments(instrument_id),
    provider_id text not null,
    state text not null default 'ACTIVE' check(state in ('ACTIVE','PAUSED')),
    created_at timestamptz not null default clock_timestamp()
);
create function pa.retain_binding() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' or (to_jsonb(new)-'state') is distinct from (to_jsonb(old)-'state') then
        raise exception 'PA account ownership is retained';
    end if;
    return new;
end $$;
create trigger pa_account_retained before update or delete on pa.account_bindings for each row execute function pa.retain_binding();

create table pa.runs (
    run_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    request jsonb not null,
    request_hash char(64) not null,
    account_id uuid not null references pa.account_bindings(account_id),
    snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    snapshot_hash char(64) not null,
    account_context jsonb not null,
    account_context_hash char(64) not null,
    model_configuration_hash char(64) not null,
    prompt_version text not null,
    analysis_run_id text unique references agent.analysis_runs(run_id),
    state text not null check(state in ('QUEUED','ANALYZING','WAITING_APPROVAL','APPROVED','EXECUTING','OBSERVING','STOPPED','PAUSED','CANCELLED','FAILED')),
    reason text,
    current_plan_id uuid,
    created_at timestamptz not null default clock_timestamp(),
    updated_at timestamptz not null default clock_timestamp(),
    unique(tenant_id,idempotency_key)
);
create function pa.retain_run_inputs() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' or (new.run_id,new.tenant_id,new.idempotency_key,new.request,new.request_hash,new.account_id,
        new.snapshot_id,new.snapshot_hash,new.account_context,new.account_context_hash,new.model_configuration_hash,new.prompt_version,new.created_at)
        is distinct from (old.run_id,old.tenant_id,old.idempotency_key,old.request,old.request_hash,old.account_id,
        old.snapshot_id,old.snapshot_hash,old.account_context,old.account_context_hash,old.model_configuration_hash,old.prompt_version,old.created_at)
        or (old.analysis_run_id is not null and new.analysis_run_id is distinct from old.analysis_run_id) then
        raise exception 'PA run input authority is immutable';
    end if;
    return new;
end $$;
create trigger pa_run_retained before update or delete on pa.runs for each row execute function pa.retain_run_inputs();

create table pa.plan_versions (
    plan_id uuid primary key,
    run_id uuid not null references pa.runs(run_id),
    revision integer not null check(revision between 0 and 8),
    parent_plan_id uuid references pa.plan_versions(plan_id),
    origin text not null check(origin in ('PA_ORIGINAL','HUMAN_EDIT')),
    body jsonb not null,
    plan_hash char(64) not null,
    analysis_evidence_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    unique(run_id,revision),unique(plan_id,run_id),
    check((revision=0 and parent_plan_id is null and origin='PA_ORIGINAL') or (revision>0 and parent_plan_id is not null and origin='HUMAN_EDIT'))
);
alter table pa.runs add foreign key(current_plan_id,run_id) references pa.plan_versions(plan_id,run_id);
alter table pa.plan_versions add foreign key(parent_plan_id,run_id) references pa.plan_versions(plan_id,run_id);
create trigger pa_plan_immutable before update or delete on pa.plan_versions for each row execute function workflow.retain_research_result();

create table pa.auto_policies (
    policy_id uuid primary key,
    account_id uuid not null references pa.account_bindings(account_id),
    body jsonb not null,
    policy_hash char(64) not null,
    qualification jsonb not null,
    qualification_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger pa_policy_immutable before update or delete on pa.auto_policies for each row execute function workflow.retain_research_result();
create table pa.policy_revocations (
    policy_id uuid primary key references pa.auto_policies(policy_id),
    reason text not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger pa_policy_revocation_immutable before update or delete on pa.policy_revocations for each row execute function workflow.retain_research_result();

create table pa.approvals (
    approval_id uuid primary key,
    run_id uuid not null references pa.runs(run_id),
    plan_id uuid not null unique,
    plan_hash char(64) not null,
    mode text not null check(mode in ('HUMAN_CONFIRMED','AUTO')),
    principal_id uuid references core.principals(principal_id),
    policy_id uuid references pa.auto_policies(policy_id),
    created_at timestamptz not null default clock_timestamp(),
    foreign key(plan_id,run_id) references pa.plan_versions(plan_id,run_id),
    check((mode='HUMAN_CONFIRMED' and principal_id is not null and policy_id is null)
       or (mode='AUTO' and policy_id is not null and principal_id is null))
);
create trigger pa_approval_immutable before update or delete on pa.approvals for each row execute function workflow.retain_research_result();
create table pa.commands (
    run_id uuid not null references pa.runs(run_id),
    idempotency_key text not null,
    request_hash char(64) not null,
    result jsonb not null,
    result_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    primary key(run_id,idempotency_key)
);
create trigger pa_command_immutable before update or delete on pa.commands for each row execute function workflow.retain_research_result();
