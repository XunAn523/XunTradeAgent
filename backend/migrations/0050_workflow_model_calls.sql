create table workflow.model_grants (
    grant_id uuid primary key,
    authority_key text not null unique,
    run_id uuid not null unique references workflow.runs(run_id),
    provider_id text not null,
    authorized_cny numeric(16,8) not null check (authorized_cny>0 and authorized_cny<=10),
    committed_cny numeric(16,8) not null default 0 check (committed_cny>=0),
    reserved_cny numeric(16,8) not null default 0 check (reserved_cny>=0),
    created_at timestamptz not null default clock_timestamp(),
    check (committed_cny+reserved_cny<=authorized_cny)
);
create table workflow.model_calls (
    call_id uuid primary key,
    run_id uuid not null references workflow.runs(run_id),
    grant_id uuid not null references workflow.model_grants(grant_id),
    generation integer not null,
    provider_id text not null,
    model text not null,
    configuration_hash char(64) not null,
    price_policy jsonb not null,
    prompt jsonb not null,
    prompt_hash char(64) not null,
    origin text not null check (origin in ('LLM_API','DETERMINISTIC_FIXTURE')),
    dispatch_id uuid references core.dispatch_tasks(dispatch_id),
    state text not null check (state in ('QUEUED','IN_FLIGHT','SUCCEEDED','REJECTED','INVALID','UNKNOWN','CANCELLED')),
    reservation_cny numeric(16,8) not null check (reservation_cny>0),
    cost_upper_cny numeric(16,8),
    response jsonb,
    response_hash char(64),
    usage jsonb,
    error_code text,
    created_at timestamptz not null default clock_timestamp(),
    completed_at timestamptz,
    unique(run_id,generation),
    check ((response is null)=(response_hash is null))
);
create function workflow.retain_model_grant() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Model budget history is retained'; end if;
    if (new.grant_id,new.authority_key,new.run_id,new.provider_id,new.authorized_cny,new.created_at)
       is distinct from (old.grant_id,old.authority_key,old.run_id,old.provider_id,old.authorized_cny,old.created_at)
       or new.committed_cny<old.committed_cny then
        raise exception 'Model grant and committed budget are immutable';
    end if;
    return new;
end $$;
create trigger model_grant_immutable before update or delete on workflow.model_grants
    for each row execute function workflow.retain_model_grant();
create function workflow.retain_model_call() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Model call history is retained'; end if;
    if (new.call_id,new.run_id,new.grant_id,new.generation,new.provider_id,new.model,new.configuration_hash,new.price_policy,
        new.prompt,new.prompt_hash,new.origin,new.reservation_cny,new.created_at)
       is distinct from (old.call_id,old.run_id,old.grant_id,old.generation,old.provider_id,old.model,old.configuration_hash,old.price_policy,
        old.prompt,old.prompt_hash,old.origin,old.reservation_cny,old.created_at)
       or (old.state in ('SUCCEEDED','REJECTED','INVALID','UNKNOWN','CANCELLED') and new is distinct from old) then
        raise exception 'Model request and terminal audit are immutable';
    end if;
    return new;
end $$;
create trigger model_call_immutable before update or delete on workflow.model_calls
    for each row execute function workflow.retain_model_call();
alter table core.worker_heartbeats drop constraint if exists worker_heartbeats_component_check;
alter table core.worker_heartbeats add constraint worker_heartbeats_component_check check
    (component in ('outbox-publisher','paper-matching','consumer-replay','factor-mining','versioned-backtest',
                  'market-collector','agent-analysis','analytics-projection','dispatch-recovery','quant-workflow','factor-proposal'));
