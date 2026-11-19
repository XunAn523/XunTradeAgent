create table workflow.bundle_qualifications (
    qualification_id uuid primary key,
    run_id uuid not null unique references workflow.runs(run_id),
    bundle_id uuid not null references workflow.strategy_bundles(bundle_id),
    independent_result_id uuid not null references workflow.research_results(result_id),
    independent_result_hash char(64) not null,
    passed boolean not null,
    scope text not null check(scope='SYNTHETIC_PAPER_ONLY'),
    real_alpha_qualified boolean not null default false check(not real_alpha_qualified),
    live_qualified boolean not null default false check(not live_qualified),
    valid_from timestamptz not null default clock_timestamp(),
    valid_to timestamptz not null default clock_timestamp()+interval '7 days',
    created_at timestamptz not null default clock_timestamp(),
    check(valid_to>valid_from)
);
create trigger bundle_qualification_immutable before update or delete on workflow.bundle_qualifications
    for each row execute function workflow.retain_research_result();
create table workflow.bundle_revocations (
    revocation_id uuid primary key,
    bundle_id uuid not null references workflow.strategy_bundles(bundle_id),
    reason text not null,
    created_at timestamptz not null default clock_timestamp()
);
create trigger bundle_revocation_immutable before update or delete on workflow.bundle_revocations
    for each row execute function workflow.retain_research_result();
