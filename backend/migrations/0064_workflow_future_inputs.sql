create table workflow.future_inputs (
    run_id uuid primary key references workflow.runs(run_id),
    spec jsonb not null,
    spec_hash char(64) not null,
    range_delivery_id uuid references market.range_deliveries(delivery_id),
    snapshot_id uuid references market.dataset_snapshots(snapshot_id),
    snapshot_hash char(64),
    manifest jsonb,
    manifest_hash char(64),
    created_at timestamptz not null default clock_timestamp(),
    check((snapshot_id is null)=(snapshot_hash is null)),
    check((manifest is null)=(manifest_hash is null)),
    check((snapshot_id is null)=(manifest is null))
);
create function workflow.retain_future_input() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Future input history is retained'; end if;
    if (new.run_id,new.spec,new.spec_hash,new.created_at) is distinct from (old.run_id,old.spec,old.spec_hash,old.created_at)
       or (old.range_delivery_id is not null and new.range_delivery_id is distinct from old.range_delivery_id)
       or (old.snapshot_id is not null and new is distinct from old) then
        raise exception 'Declared future scope and accepted input are immutable';
    end if;
    return new;
end $$;
create trigger future_input_immutable before update or delete on workflow.future_inputs
    for each row execute function workflow.retain_future_input();
create index future_workflow_waiting on workflow.runs(updated_at)
    where stage='INDEPENDENT_VALIDATION' and state='WAITING';
