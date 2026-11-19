create table workflow.study_designs (
    design_id uuid primary key,
    run_id uuid not null unique references workflow.runs(run_id),
    requirement_id uuid not null references workflow.data_requirements(requirement_id),
    snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    snapshot_hash char(64) not null,
    scope text not null check (scope in ('SYNTHETIC_TECHNICAL','UNSEEN_HOLDOUT_REQUIRED')),
    plan jsonb not null,
    plan_hash char(64) not null,
    registered_at timestamptz not null default clock_timestamp(),
    holdout_bundle_hash char(64),
    holdout_started_at timestamptz
);

create function workflow.retain_study_design() returns trigger language plpgsql as $$
begin
    if TG_OP='DELETE' then raise exception 'Study design history is retained'; end if;
    if (new.design_id,new.run_id,new.requirement_id,new.snapshot_id,new.snapshot_hash,new.scope,new.plan,new.plan_hash,new.registered_at)
       is distinct from (old.design_id,old.run_id,old.requirement_id,old.snapshot_id,old.snapshot_hash,old.scope,old.plan,old.plan_hash,old.registered_at)
       or (old.holdout_bundle_hash is not null and (new.holdout_bundle_hash,new.holdout_started_at)
            is distinct from (old.holdout_bundle_hash,old.holdout_started_at)) then
        raise exception 'Study scope and independent-validation access are immutable';
    end if;
    return new;
end $$;
create trigger study_design_immutable before update or delete on workflow.study_designs
    for each row execute function workflow.retain_study_design();
