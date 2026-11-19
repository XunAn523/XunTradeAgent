alter table workflow.bundle_qualifications add unique(qualification_id,run_id,bundle_id);
insert into trading.broker_definitions(broker_id,display_name,execution_mode,state)
    values('workflow_bundle_paper_v1','模拟数据 · 工作流目标敞口 Paper','PAPER','ENABLED') on conflict do nothing;
create table workflow.paper_bindings (
    binding_id uuid primary key,
    run_id uuid not null unique references workflow.runs(run_id),
    qualification_id uuid not null,
    bundle_id uuid not null,
    account_id uuid not null unique references trading.accounts(account_id),
    seed_snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    seed_snapshot_hash char(64) not null,
    provider_id text not null,
    instrument_id text not null,
    timeframe text not null check(timeframe='1d'),
    body jsonb not null,
    body_hash char(64) not null,
    state text not null default 'ACTIVE' check(state in ('ACTIVE','PAUSED','REVOKED')),
    effective_from timestamptz not null default clock_timestamp(),
    created_at timestamptz not null default clock_timestamp(),
    foreign key(qualification_id,run_id,bundle_id) references workflow.bundle_qualifications(qualification_id,run_id,bundle_id)
);
create function workflow.retain_paper_binding() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Workflow Paper history is retained'; end if;
    if (to_jsonb(new)-'state') is distinct from (to_jsonb(old)-'state') then
        raise exception 'Workflow Paper binding identity is immutable';
    end if;
    return new;
end $$;
create trigger paper_binding_immutable before update or delete on workflow.paper_bindings
    for each row execute function workflow.retain_paper_binding();
create table workflow.paper_targets (
    target_id uuid primary key,
    binding_id uuid not null references workflow.paper_bindings(binding_id),
    snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    decision_open timestamptz not null,
    decision_close timestamptz not null,
    decision_revision integer not null check(decision_revision>0),
    decision_bar_hash char(64) not null,
    target_exposure numeric not null check(target_exposure>=0 and target_exposure<=.25),
    stop_loss_price numeric not null check(stop_loss_price>0),
    take_profit_price numeric not null check(take_profit_price>0),
    body jsonb not null,
    body_hash char(64) not null,
    accepted_at timestamptz not null default clock_timestamp(),
    unique(binding_id,decision_open),
    check(decision_close>decision_open)
);
create trigger paper_target_immutable before update or delete on workflow.paper_targets
    for each row execute function workflow.retain_research_result();
create table workflow.paper_executions (
    execution_id uuid primary key,
    binding_id uuid not null references workflow.paper_bindings(binding_id),
    target_id uuid references workflow.paper_targets(target_id),
    execution_open timestamptz not null,
    execution_bar_hash char(64) not null,
    order_id uuid references trading.orders(order_id),
    body jsonb not null,
    body_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    unique(binding_id,execution_open)
);
create trigger paper_execution_immutable before update or delete on workflow.paper_executions
    for each row execute function workflow.retain_research_result();
create table workflow.paper_sessions (
    session_id uuid primary key,
    binding_id uuid not null references workflow.paper_bindings(binding_id),
    open_time timestamptz not null,
    close_time timestamptz not null,
    bar_hash char(64) not null,
    receipt jsonb not null,
    receipt_hash char(64) not null,
    projection_id uuid references core.analytics_projections(projection_id),
    created_at timestamptz not null default clock_timestamp(),
    unique(binding_id,open_time)
);
create function workflow.retain_paper_session() returns trigger language plpgsql as $$
begin
    if TG_OP='UPDATE' and old.projection_id is null and new.projection_id is not null
       and (to_jsonb(new)-'projection_id')=(to_jsonb(old)-'projection_id') then return new; end if;
    raise exception 'Workflow Paper session audit is immutable';
end $$;
create trigger paper_session_immutable before update or delete on workflow.paper_sessions
    for each row execute function workflow.retain_paper_session();
alter table trading.order_intents drop constraint order_intents_source_type_check;
alter table trading.order_intents add constraint order_intents_source_type_check
    check(source_type in ('MANUAL','AGENT','STRATEGY','PROTECTION','QUANT_STRATEGY'));
create function workflow.guard_paper_account() returns trigger language plpgsql as $$
declare owner_binding workflow.paper_bindings;
begin
    select * into owner_binding from workflow.paper_bindings where account_id=new.account_id;
    if found then
        if new.source_type not in ('QUANT_STRATEGY','PROTECTION')
           or new.execution_context->'workflow_bundle_target'->>'binding_id' is distinct from owner_binding.binding_id::text then
            raise exception 'Dedicated workflow Paper account requires its fixed target source';
        end if;
    elsif new.source_type='QUANT_STRATEGY' then
        raise exception 'Workflow target requires a dedicated Paper account';
    end if;
    return new;
end $$;
create trigger workflow_paper_account_guard before insert on trading.order_intents
    for each row execute function workflow.guard_paper_account();
create function workflow.lock_bundle_revocation() returns trigger language plpgsql as $$
begin
    perform pg_advisory_xact_lock(hashtextextended('workflow-bundle-authority:'||new.bundle_id::text,0));
    return new;
end $$;
create trigger bundle_revocation_lock before insert on workflow.bundle_revocations
    for each row execute function workflow.lock_bundle_revocation();
