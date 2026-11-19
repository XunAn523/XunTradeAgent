create table workflow.refinement_plans (
    plan_id uuid primary key,
    run_id uuid not null references workflow.runs(run_id),
    generation integer not null check(generation>0),
    parent_generation integer not null check(parent_generation>=0 and generation=parent_generation+1),
    action text not null check(action in ('FACTOR_SEARCH','COMBINATION')),
    body jsonb not null,
    body_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    unique(run_id,generation)
);
create trigger refinement_plan_immutable before update or delete on workflow.refinement_plans
    for each row execute function workflow.retain_research_result();
alter table workflow.attempts drop constraint attempts_state_check;
alter table workflow.attempts add constraint attempts_state_check check
    (state in ('RUNNING','INTERRUPTED','IGNORED','ADVANCE','WAIT','OBSERVE','NO_QUALIFIED_CANDIDATE','REFINE_FACTORS','REFINE_COMBINATION'));
alter table workflow.runs add constraint workflow_generation_limit check
    (generation<coalesce((request#>>'{budget,max_generations}')::integer,3));
