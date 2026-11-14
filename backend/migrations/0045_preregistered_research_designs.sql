create table factor.research_designs (
    design_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    plan_hash char(64) not null,
    plan jsonb not null,
    base_snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    registered_at timestamptz not null default clock_timestamp(),
    target_snapshot_id uuid null references market.dataset_snapshots(snapshot_id),
    request_hash char(64) null,
    holdout_start timestamptz null,
    holdout_end timestamptz null,
    run_id uuid null references factor.mining_runs(run_id),
    unique(tenant_id,idempotency_key),
    unique(run_id),
    check((target_snapshot_id is null and request_hash is null and holdout_start is null and holdout_end is null)
       or (target_snapshot_id is not null and request_hash is not null and holdout_start is not null and holdout_end is not null
           and holdout_start>registered_at and holdout_end>holdout_start)),
    check(run_id is null or target_snapshot_id is not null)
);

create function factor.freeze_research_design() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Research design history is retained'; end if;
    if (new.design_id,new.tenant_id,new.idempotency_key,new.plan_hash,new.plan,new.base_snapshot_id,new.registered_at)
       is distinct from (old.design_id,old.tenant_id,old.idempotency_key,old.plan_hash,old.plan,old.base_snapshot_id,old.registered_at)
       or (old.target_snapshot_id is not null and
           (new.target_snapshot_id,new.request_hash,new.holdout_start,new.holdout_end)
           is distinct from (old.target_snapshot_id,old.request_hash,old.holdout_start,old.holdout_end))
       or (old.run_id is not null and new.run_id is distinct from old.run_id) then
        raise exception 'Research design and admitted input are frozen';
    end if;
    return new;
end $$;
create trigger research_design_immutable before update or delete on factor.research_designs
    for each row execute function factor.freeze_research_design();
