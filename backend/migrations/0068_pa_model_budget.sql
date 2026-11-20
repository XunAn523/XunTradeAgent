create table pa.model_authorizations (
    run_id uuid primary key references pa.runs(run_id),
    grant_id uuid not null references workflow.model_grants(grant_id),
    authority_hash char(64) not null,
    provider_id text not null,
    created_at timestamptz not null default clock_timestamp(),
    unique(run_id,grant_id)
);
create trigger pa_model_authority_immutable before update or delete on pa.model_authorizations for each row execute function workflow.retain_research_result();
create table pa.model_calls (
    call_id uuid primary key,
    run_id uuid not null,
    grant_id uuid not null,
    stage text not null check(stage in ('DIAGNOSIS','DECISION')),
    request_hash char(64) not null,
    origin text not null check(origin in ('LLM_API','DETERMINISTIC_FIXTURE')),
    price_policy jsonb not null,
    state text not null check(state in ('IN_FLIGHT','SUCCEEDED','INVALID','UNKNOWN')),
    reservation_cny numeric(16,8) not null check(reservation_cny>0),
    cost_upper_cny numeric(16,8),
    response jsonb,
    response_hash char(64),
    usage jsonb,
    error_code text,
    created_at timestamptz not null default clock_timestamp(),
    completed_at timestamptz,
    unique(run_id,stage),
    foreign key(run_id,grant_id) references pa.model_authorizations(run_id,grant_id),
    check((response is null)=(response_hash is null))
);
create function pa.retain_model_call() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' or (new.call_id,new.run_id,new.grant_id,new.stage,new.request_hash,new.origin,new.price_policy,new.reservation_cny,new.created_at)
        is distinct from (old.call_id,old.run_id,old.grant_id,old.stage,old.request_hash,old.origin,old.price_policy,old.reservation_cny,old.created_at)
        or (old.state<>'IN_FLIGHT' and new is distinct from old) then raise exception 'PA model call audit is retained'; end if;
    return new;
end $$;
create trigger pa_model_call_immutable before update or delete on pa.model_calls for each row execute function pa.retain_model_call();

create or replace function workflow.guard_campaign_member() returns trigger language plpgsql as $$
declare campaign workflow.model_campaigns; parent workflow.campaign_members;
begin
    select * into campaign from workflow.model_campaigns where grant_id=new.grant_id for update;
    if not found or new.sequence>=campaign.max_runs or
        (select count(*) from workflow.campaign_members where grant_id=new.grant_id)+(select count(*) from pa.model_authorizations where grant_id=new.grant_id)>=campaign.max_runs
        then raise exception 'Campaign activity limit exceeded'; end if;
    if new.purpose='ROOT' then
        if new.run_id<>campaign.root_run_id then raise exception 'Campaign root differs'; end if;
    else
        select * into parent from workflow.campaign_members where run_id=new.parent_run_id;
        if not found or parent.grant_id<>new.grant_id or new.sequence<=parent.sequence
           or exists(select 1 from workflow.model_grants where run_id=new.run_id) then raise exception 'Campaign parent or inherited budget differs'; end if;
    end if;
    return new;
end $$;
create or replace function workflow.guard_campaign_model_call() returns trigger language plpgsql as $$
declare request_limit integer;
begin
    perform 1 from workflow.model_grants where grant_id=new.grant_id for update;
    select p.max_model_requests into request_limit from workflow.campaign_members m
        join workflow.model_campaigns p using(grant_id) where m.run_id=new.run_id and m.grant_id=new.grant_id;
    if not found then raise exception 'Model request lacks campaign authority'; end if;
    if (select count(*) from workflow.model_calls where grant_id=new.grant_id)+(select count(*) from pa.model_calls where grant_id=new.grant_id)>=request_limit then
        raise exception 'Campaign model request limit exhausted'; end if;
    return new;
end $$;
create function pa.guard_model_authority() returns trigger language plpgsql as $$
declare limit_runs integer;
begin
    perform 1 from workflow.model_grants where grant_id=new.grant_id for update;
    select max_runs into limit_runs from workflow.model_campaigns where grant_id=new.grant_id for update;
    if (select count(*) from workflow.campaign_members where grant_id=new.grant_id)+(select count(*) from pa.model_authorizations where grant_id=new.grant_id)>=limit_runs then
        raise exception 'Campaign activity limit exceeded'; end if;
    return new;
end $$;
create trigger pa_model_authority_guard before insert on pa.model_authorizations for each row execute function pa.guard_model_authority();
create function pa.guard_model_request() returns trigger language plpgsql as $$
declare limit_requests integer;
begin
    perform 1 from workflow.model_grants where grant_id=new.grant_id for update;
    select max_model_requests into limit_requests from workflow.model_campaigns where grant_id=new.grant_id;
    if (select count(*) from workflow.model_calls where grant_id=new.grant_id)+(select count(*) from pa.model_calls where grant_id=new.grant_id)>=limit_requests then
        raise exception 'Campaign model request limit exhausted'; end if;
    return new;
end $$;
create trigger pa_model_request_guard before insert on pa.model_calls for each row execute function pa.guard_model_request();
