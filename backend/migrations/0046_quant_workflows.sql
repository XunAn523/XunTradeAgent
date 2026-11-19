create schema workflow;

create table workflow.runs (
    run_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    request_hash char(64) not null,
    request jsonb not null,
    state text not null check (state in ('QUEUED','RUNNING','PAUSED','WAITING','OBSERVING',
        'CANCELLED','COMPLETED','NO_QUALIFIED_CANDIDATE','BUDGET_EXHAUSTED','FAILED')),
    stage text not null,
    generation integer not null default 0 check (generation>=0),
    current_step_id uuid,
    stage_attempts integer not null default 0 check (stage_attempts>=0),
    version integer not null default 0,
    reason text,
    created_at timestamptz not null default clock_timestamp(),
    updated_at timestamptz not null default clock_timestamp(),
    unique(tenant_id,idempotency_key)
);

create table workflow.steps (
    step_id uuid primary key,
    run_id uuid not null references workflow.runs(run_id),
    generation integer not null check (generation>=0),
    stage text not null,
    state text not null check (state in ('QUEUED','RUNNING','WAITING','SUCCEEDED','CANCELLED','STOPPED')),
    dispatch_id uuid references core.dispatch_tasks(dispatch_id),
    result jsonb,
    result_hash char(64),
    created_at timestamptz not null default clock_timestamp(),
    completed_at timestamptz,
    unique(run_id,generation,stage),
    check ((result is null)=(result_hash is null))
);
alter table workflow.runs add foreign key (current_step_id) references workflow.steps(step_id);
create index workflow_runs_current on workflow.runs(tenant_id,created_at,run_id);

create table workflow.attempts (
    attempt_id uuid primary key,
    step_id uuid not null references workflow.steps(step_id),
    dispatch_id uuid not null references core.dispatch_tasks(dispatch_id),
    delivery_count integer not null,
    state text not null check (state in ('RUNNING','INTERRUPTED','IGNORED','ADVANCE','WAIT','OBSERVE','NO_QUALIFIED_CANDIDATE')),
    result jsonb,
    result_hash char(64),
    created_at timestamptz not null default clock_timestamp(),
    completed_at timestamptz,
    unique(dispatch_id,delivery_count),
    check ((result is null)=(result_hash is null))
);

create function workflow.retain_run() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Workflow history is retained'; end if;
    if (new.run_id,new.tenant_id,new.idempotency_key,new.request_hash,new.request,new.created_at)
       is distinct from (old.run_id,old.tenant_id,old.idempotency_key,old.request_hash,old.request,old.created_at)
       or new.stage_attempts<old.stage_attempts or new.generation<old.generation then
        raise exception 'Workflow identity and consumed budget are immutable';
    end if;
    return new;
end $$;
create trigger workflow_identity before update or delete on workflow.runs
    for each row execute function workflow.retain_run();

create function workflow.retain_step() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Workflow step history is retained'; end if;
    if (new.step_id,new.run_id,new.generation,new.stage,new.created_at)
       is distinct from (old.step_id,old.run_id,old.generation,old.stage,old.created_at)
       or (old.result is not null and (new.result,new.result_hash) is distinct from (old.result,old.result_hash)) then
        raise exception 'Workflow step identity and accepted result are immutable';
    end if;
    return new;
end $$;
create trigger workflow_step_identity before update or delete on workflow.steps
    for each row execute function workflow.retain_step();

create function workflow.retain_attempt() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Workflow attempt history is retained'; end if;
    if (new.attempt_id,new.step_id,new.dispatch_id,new.delivery_count,new.created_at)
       is distinct from (old.attempt_id,old.step_id,old.dispatch_id,old.delivery_count,old.created_at)
       or (old.state<>'RUNNING' and new is distinct from old) then
        raise exception 'Workflow attempt identity and completed receipt are immutable';
    end if;
    return new;
end $$;
create trigger workflow_attempt_identity before update or delete on workflow.attempts
    for each row execute function workflow.retain_attempt();

alter table core.worker_heartbeats drop constraint if exists worker_heartbeats_component_check;
alter table core.worker_heartbeats add constraint worker_heartbeats_component_check check
    (component in ('outbox-publisher','paper-matching','consumer-replay','factor-mining','versioned-backtest',
                  'market-collector','agent-analysis','analytics-projection','dispatch-recovery','quant-workflow'));
