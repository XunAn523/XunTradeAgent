create table workflow.runtime_successors (
    parent_run_id uuid primary key references workflow.runs(run_id),
    child_run_id uuid not null unique references workflow.runs(run_id),
    contrast_result_id uuid not null references workflow.research_results(result_id),
    body jsonb not null,
    body_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp(),
    check(parent_run_id<>child_run_id)
);
create trigger runtime_successor_immutable before update or delete on workflow.runtime_successors
    for each row execute function workflow.retain_research_result();
