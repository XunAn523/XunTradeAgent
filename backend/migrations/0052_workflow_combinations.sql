create table workflow.combination_sets (
    set_id uuid primary key,
    run_id uuid not null references workflow.runs(run_id),
    generation integer not null check(generation>=0),
    role_result_id uuid not null references workflow.research_results(result_id),
    body jsonb not null,
    body_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    unique(run_id,generation)
);
create trigger combination_set_immutable before update or delete on workflow.combination_sets
    for each row execute function workflow.retain_research_result();
