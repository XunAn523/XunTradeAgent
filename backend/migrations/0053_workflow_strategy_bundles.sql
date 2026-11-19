create table workflow.strategy_bundles (
    bundle_id uuid primary key,
    run_id uuid not null references workflow.runs(run_id),
    generation integer not null check(generation>=0),
    combination_set_id uuid not null references workflow.combination_sets(set_id),
    bundle_hash char(64) not null,
    body jsonb not null,
    created_at timestamptz not null default clock_timestamp(),
    unique(run_id,generation,bundle_hash)
);
create trigger strategy_bundle_immutable before update or delete on workflow.strategy_bundles
    for each row execute function workflow.retain_research_result();
create table workflow.backtest_admissions (
    admission_id uuid primary key,
    run_id uuid not null references workflow.runs(run_id),
    generation integer not null check(generation>=0),
    kind text not null check(kind in ('RESEARCH','ABLATION','INDEPENDENT')),
    trial_count integer not null check(trial_count>0 and trial_count<=24),
    input_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger backtest_admission_immutable before update or delete on workflow.backtest_admissions
    for each row execute function workflow.retain_research_result();
create table workflow.strategy_selections (
    run_id uuid primary key references workflow.runs(run_id),
    bundle_id uuid not null references workflow.strategy_bundles(bundle_id),
    research_result_id uuid not null references workflow.research_results(result_id),
    rationale jsonb not null,
    rationale_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger strategy_selection_immutable before update or delete on workflow.strategy_selections
    for each row execute function workflow.retain_research_result();
