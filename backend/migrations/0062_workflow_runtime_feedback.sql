alter table workflow.backtest_admissions drop constraint backtest_admissions_kind_check;
alter table workflow.backtest_admissions add constraint backtest_admissions_kind_check
    check(kind in ('RESEARCH','ABLATION','INDEPENDENT','RUNTIME'));
create unique index runtime_contrast_admission on workflow.backtest_admissions(run_id,generation,input_hash) where kind='RUNTIME';
create table workflow.runtime_feedback_plans (
    run_id uuid primary key references workflow.runs(run_id),
    binding_id uuid not null references workflow.paper_bindings(binding_id),
    runtime_result_id uuid not null references workflow.research_results(result_id),
    snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    body jsonb not null,
    body_hash char(64) not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger runtime_feedback_plan_immutable before update or delete on workflow.runtime_feedback_plans
    for each row execute function workflow.retain_research_result();
