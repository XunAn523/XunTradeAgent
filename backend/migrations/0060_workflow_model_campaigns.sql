alter table workflow.model_grants add unique(grant_id,run_id);
create table workflow.model_campaigns (
    grant_id uuid primary key references workflow.model_grants(grant_id),
    root_run_id uuid not null unique references workflow.runs(run_id),
    max_runs integer not null check(max_runs between 1 and 3),
    max_model_requests integer not null default 8 check(max_model_requests=8),
    max_backtests integer not null check(max_backtests=max_runs*24),
    created_at timestamptz not null default clock_timestamp(),
    foreign key(grant_id,root_run_id) references workflow.model_grants(grant_id,run_id)
);
create table workflow.campaign_members (
    run_id uuid primary key references workflow.runs(run_id),
    grant_id uuid not null references workflow.model_campaigns(grant_id),
    parent_run_id uuid,
    sequence integer not null check(sequence between 0 and 2),
    purpose text not null check(purpose in ('ROOT','TECHNICAL_ACCEPTANCE','RUNTIME_FEEDBACK')),
    evidence_hash char(64) not null,
    feedback_result_id uuid references workflow.research_results(result_id),
    created_at timestamptz not null default clock_timestamp(),
    unique(grant_id,sequence),
    unique(run_id,grant_id),
    unique(parent_run_id,purpose),
    foreign key(parent_run_id,grant_id) references workflow.campaign_members(run_id,grant_id),
    check((purpose='ROOT' and parent_run_id is null and sequence=0 and feedback_result_id is null)
       or (purpose='TECHNICAL_ACCEPTANCE' and parent_run_id is not null and sequence>0 and feedback_result_id is null)
       or (purpose='RUNTIME_FEEDBACK' and parent_run_id is not null and sequence>0 and feedback_result_id is not null))
);
create trigger model_campaign_immutable before update or delete on workflow.model_campaigns
    for each row execute function workflow.retain_research_result();
create trigger campaign_member_immutable before update or delete on workflow.campaign_members
    for each row execute function workflow.retain_research_result();

create function workflow.guard_campaign_member() returns trigger language plpgsql as $$
declare campaign workflow.model_campaigns; parent workflow.campaign_members;
begin
    select * into campaign from workflow.model_campaigns where grant_id=new.grant_id for update;
    if not found or new.sequence>=campaign.max_runs then raise exception 'Campaign activity limit exceeded'; end if;
    if new.purpose='ROOT' then
        if new.run_id<>campaign.root_run_id then raise exception 'Campaign root differs'; end if;
    else
        select * into parent from workflow.campaign_members where run_id=new.parent_run_id;
        if not found or parent.grant_id<>new.grant_id or new.sequence<=parent.sequence
           or exists(select 1 from workflow.model_grants where run_id=new.run_id) then
            raise exception 'Campaign parent or inherited budget differs';
        end if;
    end if;
    return new;
end $$;
create trigger campaign_member_guard before insert on workflow.campaign_members
    for each row execute function workflow.guard_campaign_member();

create function workflow.initialize_model_campaign() returns trigger language plpgsql as $$
declare request_body jsonb; request_identity text; run_limit integer;
begin
    select request,request_hash into request_body,request_identity from workflow.runs where run_id=new.run_id;
    run_limit=least(3,coalesce((request_body#>>'{budget,max_generations}')::integer,3));
    insert into workflow.model_campaigns(grant_id,root_run_id,max_runs,max_backtests) values(new.grant_id,new.run_id,run_limit,24*run_limit);
    insert into workflow.campaign_members(run_id,grant_id,sequence,purpose,evidence_hash) values(new.run_id,new.grant_id,0,'ROOT',request_identity);
    return new;
end $$;
insert into workflow.model_campaigns(grant_id,root_run_id,max_runs,max_backtests)
    select g.grant_id,g.run_id,least(3,coalesce((r.request#>>'{budget,max_generations}')::integer,3)),
        24*least(3,coalesce((r.request#>>'{budget,max_generations}')::integer,3))
    from workflow.model_grants g join workflow.runs r using(run_id);
insert into workflow.campaign_members(run_id,grant_id,sequence,purpose,evidence_hash)
    select g.run_id,g.grant_id,0,'ROOT',r.request_hash from workflow.model_grants g join workflow.runs r using(run_id);
create trigger model_campaign_root after insert on workflow.model_grants
    for each row execute function workflow.initialize_model_campaign();

create function workflow.guard_campaign_model_call() returns trigger language plpgsql as $$
declare request_limit integer;
begin
    perform 1 from workflow.model_grants where grant_id=new.grant_id for update;
    select p.max_model_requests into request_limit from workflow.campaign_members m
        join workflow.model_campaigns p using(grant_id) where m.run_id=new.run_id and m.grant_id=new.grant_id;
    if not found then raise exception 'Model request lacks campaign authority'; end if;
    if (select count(*) from workflow.model_calls where grant_id=new.grant_id)>=request_limit then
        raise exception 'Campaign model request limit exhausted';
    end if;
    return new;
end $$;
create trigger campaign_model_call_guard before insert on workflow.model_calls
    for each row execute function workflow.guard_campaign_model_call();
