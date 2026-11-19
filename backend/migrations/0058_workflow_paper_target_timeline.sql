alter table workflow.paper_targets add column recorded_at timestamptz not null default clock_timestamp();
alter table workflow.paper_targets add constraint paper_target_closed_before_acceptance
    check(decision_close<=accepted_at and decision_close<=recorded_at);
create function workflow.guard_target_timeline() returns trigger language plpgsql as $$
declare binding workflow.paper_bindings; qualification workflow.bundle_qualifications; input_snapshot market.dataset_snapshots;
begin
    select * into binding from workflow.paper_bindings where binding_id=new.binding_id;
    if not found then raise exception 'Workflow target binding is missing'; end if;
    perform pg_advisory_xact_lock(hashtextextended('workflow-bundle-authority:'||binding.bundle_id::text,0));
    select * into binding from workflow.paper_bindings where binding_id=new.binding_id for share;
    select * into qualification from workflow.bundle_qualifications where qualification_id=binding.qualification_id for share;
    if binding.state<>'ACTIVE' or not qualification.passed or qualification.scope<>'SYNTHETIC_PAPER_ONLY'
       or new.accepted_at<binding.effective_from or new.accepted_at<qualification.valid_from or new.accepted_at>=qualification.valid_to
       or exists(select 1 from workflow.bundle_revocations r where r.bundle_id=binding.bundle_id)
       or exists(select 1 from workflow.runs r where r.run_id=binding.run_id and r.state in ('PAUSED','CANCELLED','FAILED','BUDGET_EXHAUSTED')) then
        raise exception 'Workflow target lacks current qualified binding authority';
    end if;
    select * into input_snapshot from market.dataset_snapshots where snapshot_id=new.snapshot_id;
    if input_snapshot.state<>'READY' or input_snapshot.end_at<>new.decision_close
       or input_snapshot.snapshot_hash is distinct from new.body->>'snapshot_hash'
       or binding.body->>'bundle_hash' is distinct from new.body->>'bundle_hash'
       or new.body->'quote'->>'source_hash' is distinct from new.decision_bar_hash
       or (new.body->'quote'->>'observed_at')::timestamptz is distinct from new.decision_close then
        raise exception 'Workflow target snapshot or decision identity is invalid';
    end if;
    return new;
end $$;
create trigger workflow_target_timeline before insert on workflow.paper_targets
    for each row execute function workflow.guard_target_timeline();
