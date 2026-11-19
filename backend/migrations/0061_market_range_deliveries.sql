create table market.synthetic_streams (
    instrument_id text primary key references market.instruments(instrument_id),
    descriptor jsonb not null,
    descriptor_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger synthetic_stream_immutable before update or delete on market.synthetic_streams
    for each row execute function workflow.retain_research_result();
create table market.range_deliveries (
    delivery_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    request_key text not null,
    request jsonb not null,
    request_hash char(64) not null,
    plan jsonb,
    plan_hash char(64),
    state text not null check(state in ('REQUESTED','COLLECTING','WAITING_WINDOW','WAITING_METADATA','WAITING_CH','READY','FAILED')),
    reason text,
    generation integer not null default 0 check(generation between 0 and 3),
    attempts integer not null default 0 check(attempts>=0),
    dispatch_id uuid references core.dispatch_tasks(dispatch_id),
    batch_id uuid references market.ingestion_batches(batch_id),
    snapshot_id uuid references market.dataset_snapshots(snapshot_id),
    projection_id uuid references core.analytics_projections(projection_id),
    manifest jsonb,
    manifest_hash char(64),
    created_at timestamptz not null default clock_timestamp(),
    updated_at timestamptz not null default clock_timestamp(),
    unique(tenant_id,request_key),
    check((plan is null)=(plan_hash is null)),
    check((manifest is null)=(manifest_hash is null)),
    check(state<>'READY' or (snapshot_id is not null and projection_id is not null and manifest is not null))
);
create table market.range_captures (
    delivery_id uuid not null references market.range_deliveries(delivery_id),
    generation integer not null,
    batch_id uuid references market.ingestion_batches(batch_id),
    body jsonb not null,
    body_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    primary key(delivery_id,generation)
);
create trigger range_capture_immutable before update or delete on market.range_captures
    for each row execute function workflow.retain_research_result();
create index range_delivery_waiting on market.range_deliveries(state,created_at) where state<>'READY';
create table market.range_consumers (
    delivery_id uuid not null references market.range_deliveries(delivery_id),
    run_id uuid not null references workflow.runs(run_id),
    generation integer not null,
    stage text not null,
    created_at timestamptz not null default clock_timestamp(),
    primary key(delivery_id,run_id,generation,stage)
);
create trigger range_consumer_immutable before update or delete on market.range_consumers
    for each row execute function workflow.retain_research_result();
create function market.retain_range_delivery() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Data range history is retained'; end if;
    if (new.delivery_id,new.tenant_id,new.request_key,new.request,new.request_hash,new.created_at)
       is distinct from (old.delivery_id,old.tenant_id,old.request_key,old.request,old.request_hash,old.created_at)
       or new.attempts<old.attempts or new.generation<old.generation
       or (old.plan is not null and (new.plan,new.plan_hash) is distinct from (old.plan,old.plan_hash))
       or (old.state='READY' and new is distinct from old)
       or (old.manifest is not null and (new.manifest,new.manifest_hash,new.snapshot_id) is distinct from (old.manifest,old.manifest_hash,old.snapshot_id)) then
        raise exception 'Data range identity, plan and accepted delivery are immutable';
    end if;
    return new;
end $$;
create trigger range_delivery_immutable before update or delete on market.range_deliveries
    for each row execute function market.retain_range_delivery();
alter table workflow.data_requirements add column range_delivery_id uuid references market.range_deliveries(delivery_id);
