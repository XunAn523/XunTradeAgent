alter table market.range_deliveries add column last_request_dispatch_id uuid references core.dispatch_tasks(dispatch_id);
create or replace function market.retain_range_delivery() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Data range history is retained'; end if;
    if (new.delivery_id,new.tenant_id,new.request_key,new.request,new.request_hash,new.created_at)
       is distinct from (old.delivery_id,old.tenant_id,old.request_key,old.request,old.request_hash,old.created_at)
       or new.attempts<old.attempts or new.generation<old.generation
       or (new.generation=old.generation and new.last_request_dispatch_id is distinct from old.last_request_dispatch_id)
       or (new.generation>old.generation and new.last_request_dispatch_id is null)
       or (old.plan is not null and (new.plan,new.plan_hash) is distinct from (old.plan,old.plan_hash))
       or (old.state='READY' and new is distinct from old)
       or (old.manifest is not null and (new.manifest,new.manifest_hash,new.snapshot_id) is distinct from (old.manifest,old.manifest_hash,old.snapshot_id)) then
        raise exception 'Data range identity, plan and accepted delivery are immutable';
    end if;
    return new;
end $$;
create table market.ingestion_batch_events (
    batch_id uuid not null references market.ingestion_batches(batch_id),
    ordinal integer not null check(ordinal>=0),
    event_id uuid not null references core.outbox_events(event_id),
    bar_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    primary key(batch_id,ordinal)
);
create index ingestion_batch_event_reference on market.ingestion_batch_events(event_id);
create trigger ingestion_batch_event_immutable before update or delete on market.ingestion_batch_events
    for each row execute function workflow.retain_research_result();
