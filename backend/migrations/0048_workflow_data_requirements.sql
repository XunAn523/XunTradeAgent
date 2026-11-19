create table workflow.data_requirements (
    requirement_id uuid primary key,
    run_id uuid not null unique references workflow.runs(run_id),
    request_hash char(64) not null,
    request jsonb not null,
    state text not null check (state in ('REQUESTED','WAITING','READY')),
    reason text,
    snapshot_id uuid references market.dataset_snapshots(snapshot_id),
    collection_dispatch_id uuid references core.dispatch_tasks(dispatch_id),
    delivery jsonb,
    delivery_hash char(64),
    created_at timestamptz not null default clock_timestamp(),
    updated_at timestamptz not null default clock_timestamp(),
    check ((delivery is null)=(delivery_hash is null)),
    check (state<>'READY' or (delivery is not null and snapshot_id is not null))
);
create function workflow.retain_data_requirement() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Data requirement history is retained'; end if;
    if (new.requirement_id,new.run_id,new.request_hash,new.request,new.created_at)
       is distinct from (old.requirement_id,old.run_id,old.request_hash,old.request,old.created_at)
       or (old.delivery is not null and (new.snapshot_id,new.delivery,new.delivery_hash)
           is distinct from (old.snapshot_id,old.delivery,old.delivery_hash)) then
        raise exception 'Data requirement and accepted delivery are immutable';
    end if;
    return new;
end $$;
create trigger data_requirement_immutable before update or delete on workflow.data_requirements
    for each row execute function workflow.retain_data_requirement();
