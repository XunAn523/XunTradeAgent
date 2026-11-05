alter table strategy.user_strategy_revisions alter column compiler_version set default 'python_strategy.v2';

create table if not exists strategy.user_strategy_evaluation_runs (
    run_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    strategy_id uuid not null,
    strategy_revision integer not null,
    dataset_snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    input_hash char(64) not null,
    input_json jsonb not null,
    result_json jsonb not null,
    state text not null check (state in ('SUCCEEDED','UNAVAILABLE','FAILED')),
    created_at timestamptz not null default now(),
    foreign key (strategy_id,strategy_revision)
        references strategy.user_strategy_revisions(strategy_id,revision),
    unique (tenant_id,input_hash)
);

create index if not exists idx_user_strategy_evaluation_history
    on strategy.user_strategy_evaluation_runs (tenant_id,strategy_id,created_at desc);
