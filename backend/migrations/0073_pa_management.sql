create table pa.management_requests (
    request_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    principal_id uuid not null references core.principals(principal_id),
    kind text not null check(kind in ('LINK_MODEL','EXTEND_PA_ACTIVITIES','AUTO_POLICY')),
    grant_id uuid not null references workflow.model_grants(grant_id),
    payload jsonb not null,
    payload_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    unique(tenant_id,kind,payload_hash)
);
create trigger pa_management_request_retained before update or delete on pa.management_requests for each row execute function workflow.retain_research_result();
create table pa.management_decisions (
    request_id uuid primary key references pa.management_requests(request_id),
    decision text not null check(decision in ('APPROVED','REJECTED')),
    principal_id uuid not null references core.principals(principal_id),
    result jsonb not null,
    result_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger pa_management_decision_retained before update or delete on pa.management_decisions for each row execute function workflow.retain_research_result();
create table pa.management_commands (
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    request_hash char(64) not null,
    result jsonb not null,
    result_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    primary key(tenant_id,idempotency_key)
);
create trigger pa_management_command_retained before update or delete on pa.management_commands for each row execute function workflow.retain_research_result();
create table pa.activity_extensions (
    extension_id uuid primary key,
    request_id uuid not null unique references pa.management_decisions(request_id),
    grant_id uuid not null references workflow.model_grants(grant_id),
    base_revision integer not null check(base_revision>=0),
    additional_activities integer not null check(additional_activities between 1 and 8),
    created_at timestamptz not null default clock_timestamp(),
    unique(grant_id,base_revision)
);
create trigger pa_activity_extension_retained before update or delete on pa.activity_extensions for each row execute function workflow.retain_research_result();
create function pa.activity_limit(identifier uuid) returns integer language sql stable as $$
    select p.max_runs+coalesce((select sum(x.additional_activities)::int from pa.activity_extensions x where x.grant_id=identifier),0)
    from workflow.model_campaigns p where p.grant_id=identifier
$$;
create function pa.guard_extension() returns trigger language plpgsql as $$
declare proposal pa.management_requests; review pa.management_decisions; revision integer;
begin
    perform 1 from workflow.model_grants where grant_id=new.grant_id for update;
    select * into proposal from pa.management_requests where request_id=new.request_id;
    select * into review from pa.management_decisions where request_id=new.request_id;
    select count(*) into revision from pa.activity_extensions where grant_id=new.grant_id;
    if proposal.kind<>'EXTEND_PA_ACTIVITIES' or proposal.grant_id<>new.grant_id or review.decision<>'APPROVED'
        or revision<>new.base_revision or (proposal.payload->>'base_revision')::int<>new.base_revision
        or (proposal.payload->>'additional_activities')::int<>new.additional_activities
        or pa.activity_limit(new.grant_id)+new.additional_activities>32 then
        raise exception 'PA activity extension requires current reviewed authority';
    end if;
    return new;
end $$;
create trigger pa_activity_extension_guard before insert on pa.activity_extensions for each row execute function pa.guard_extension();
create or replace function pa.guard_model_authority() returns trigger language plpgsql as $$
declare limit_runs integer;
begin
    perform 1 from workflow.model_grants where grant_id=new.grant_id for update;
    select pa.activity_limit(new.grant_id) into limit_runs;
    if (select count(*) from workflow.campaign_members where grant_id=new.grant_id)+(select count(*) from pa.model_authorizations where grant_id=new.grant_id)>=limit_runs then
        raise exception 'Campaign activity limit exceeded';
    end if;
    return new;
end $$;
alter table pa.auto_policies add column management_request_id uuid unique references pa.management_decisions(request_id);
create table pa.policy_expiries (
    policy_id uuid primary key references pa.auto_policies(policy_id),
    dispatch_id uuid not null unique references core.dispatch_tasks(dispatch_id),
    expires_at timestamptz not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger pa_policy_expiry_retained before update or delete on pa.policy_expiries for each row execute function workflow.retain_research_result();
