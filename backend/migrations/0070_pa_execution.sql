create table pa.provisioning (
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    request_hash char(64) not null,
    account_id uuid not null unique references pa.account_bindings(account_id),
    created_at timestamptz not null default clock_timestamp(),
    primary key(tenant_id,idempotency_key)
);
create trigger pa_provision_retained before update or delete on pa.provisioning for each row execute function workflow.retain_research_result();
create table pa.executions (
    plan_id uuid primary key references pa.plan_versions(plan_id),
    approval_id uuid not null unique references pa.approvals(approval_id),
    order_id uuid references trading.orders(order_id),
    receipt jsonb not null,
    receipt_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger pa_execution_retained before update or delete on pa.executions for each row execute function workflow.retain_research_result();
create function pa.exclusive_binding() returns trigger language plpgsql as $$
begin
    perform 1 from trading.accounts where account_id=new.account_id for update;
    if exists(select 1 from workflow.paper_bindings where account_id=new.account_id)
        or exists(select 1 from trading.order_intents where account_id=new.account_id)
        or exists(select 1 from trading.positions where account_id=new.account_id and net_quantity<>0) then
        raise exception 'PA requires a fresh exclusively managed Paper account';
    end if;
    return new;
end $$;
create trigger pa_exclusive_account before insert on pa.account_bindings for each row execute function pa.exclusive_binding();
create function pa.prevent_other_manager() returns trigger language plpgsql as $$
begin
    if exists(select 1 from pa.account_bindings where account_id=new.account_id) then
        raise exception 'PA account already has its exclusive manager';
    end if;
    return new;
end $$;
create trigger pa_no_bundle_takeover before insert on workflow.paper_bindings for each row execute function pa.prevent_other_manager();
create function pa.serialize_revocation() returns trigger language plpgsql as $$
begin
    perform pg_advisory_xact_lock(hashtextextended('pa-policy:'||new.policy_id::text,0));
    return new;
end $$;
create trigger pa_revocation_authority before insert on pa.policy_revocations for each row execute function pa.serialize_revocation();
create function pa.guard_order() returns trigger language plpgsql as $$
declare owner pa.account_bindings%rowtype;
begin
    select * into owner from pa.account_bindings where account_id=new.account_id;
    if not found then return new; end if;
    if new.source_type='AGENT' and exists(
        select 1 from pa.plan_versions p join pa.runs r using(run_id) join pa.approvals a using(plan_id)
        where p.plan_id::text=new.source_id and r.account_id=new.account_id and r.current_plan_id=p.plan_id
        and a.plan_hash=p.plan_hash and r.state='APPROVED' and owner.state='ACTIVE'
        and new.client_order_id='pa-plan:'||p.plan_id::text
        and new.execution_context->'pa_plan'->>'plan_hash'=p.plan_hash
        and new.execution_context->'pa_plan'->>'approval_id'=a.approval_id::text
    ) then return new; end if;
    if new.source_type='PROTECTION' and exists(
        select 1 from trading.orders o join trading.order_intents i using(order_intent_id)
        where o.order_id::text=new.execution_context->'protection'->>'origin_order_id'
        and i.account_id=new.account_id and i.instrument_id=new.instrument_id
        and i.execution_context ? 'pa_plan' and new.side='SELL'
    ) then return new; end if;
    raise exception 'PA account requires an approved plan or its owned protective exit';
end $$;
create trigger pa_approved_order before insert on trading.order_intents for each row execute function pa.guard_order();
