create table pa.data_requests (
    request_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    request jsonb not null,
    request_hash char(64) not null,
    account_id uuid not null references pa.account_bindings(account_id),
    state text not null check(state in ('QUEUED','WAITING_DATA','ANALYZING','PAUSED','CANCELLED','FAILED')),
    reason text,
    dispatch_id uuid references core.dispatch_tasks(dispatch_id),
    range_delivery_id uuid references market.range_deliveries(delivery_id),
    created_at timestamptz not null default clock_timestamp(),
    updated_at timestamptz not null default clock_timestamp(),
    unique(tenant_id,idempotency_key)
);
create function pa.retain_data_request() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' or (new.request_id,new.tenant_id,new.idempotency_key,new.request,new.request_hash,new.account_id,new.created_at)
        is distinct from (old.request_id,old.tenant_id,old.idempotency_key,old.request,old.request_hash,old.account_id,old.created_at)
        or (old.range_delivery_id is not null and new.range_delivery_id is distinct from old.range_delivery_id) then
        raise exception 'PA data request authority is retained';
    end if;
    return new;
end $$;
create trigger pa_data_request_immutable before update or delete on pa.data_requests for each row execute function pa.retain_data_request();
create table pa.range_consumers (
    delivery_id uuid not null references market.range_deliveries(delivery_id),
    request_id uuid not null references pa.data_requests(request_id),
    created_at timestamptz not null default clock_timestamp(),
    primary key(delivery_id,request_id)
);
create trigger pa_range_consumer_immutable before update or delete on pa.range_consumers for each row execute function workflow.retain_research_result();
create table pa.stage_results (
    result_id uuid primary key,
    run_id uuid not null references pa.runs(run_id),
    stage text not null check(stage in ('DIAGNOSIS','DECISION','RECONCILIATION')),
    metadata jsonb not null,
    metadata_hash char(64) not null,
    result_hash char(64) not null,
    projection_id uuid not null references core.analytics_projections(projection_id),
    created_at timestamptz not null default clock_timestamp(),
    unique(run_id,stage)
);
create trigger pa_result_immutable before update or delete on pa.stage_results for each row execute function workflow.retain_research_result();
alter table pa.model_calls add column request_artifact_id uuid references core.artifacts(artifact_id);
alter table pa.model_calls add check(origin<>'LLM_API' or request_artifact_id is not null);
create or replace function pa.retain_model_call() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' or (new.call_id,new.run_id,new.grant_id,new.stage,new.request_hash,new.origin,new.price_policy,new.reservation_cny,new.created_at,new.request_artifact_id)
        is distinct from (old.call_id,old.run_id,old.grant_id,old.stage,old.request_hash,old.origin,old.price_policy,old.reservation_cny,old.created_at,old.request_artifact_id)
        or (old.state<>'IN_FLIGHT' and new is distinct from old) then raise exception 'PA model call audit is retained'; end if;
    return new;
end $$;
alter table core.worker_heartbeats drop constraint if exists worker_heartbeats_component_check;
alter table core.worker_heartbeats add constraint worker_heartbeats_component_check check
    (component in ('outbox-publisher','paper-matching','consumer-replay','factor-mining','versioned-backtest',
        'market-collector','agent-analysis','analytics-projection','dispatch-recovery','quant-workflow','factor-proposal','pa-workflow'));
