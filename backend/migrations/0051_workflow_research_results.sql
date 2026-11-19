create table workflow.research_results (
    result_id uuid primary key,
    run_id uuid not null references workflow.runs(run_id),
    generation integer not null check(generation>=0),
    kind text not null,
    metadata jsonb not null,
    metadata_hash char(64) not null,
    result_hash char(64) not null,
    projection_id uuid not null references core.analytics_projections(projection_id),
    created_at timestamptz not null default clock_timestamp(),
    unique(run_id,generation,kind)
);
create function workflow.retain_research_result() returns trigger language plpgsql as $$
begin
    raise exception 'Workflow research results are immutable';
end $$;
create trigger research_result_immutable before update or delete on workflow.research_results
    for each row execute function workflow.retain_research_result();
