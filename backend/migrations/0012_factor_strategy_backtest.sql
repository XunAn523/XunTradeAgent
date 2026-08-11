create table if not exists factor.feature_registry_versions (
    registry_id text not null,
    version text not null,
    features_json jsonb not null,
    source_ref text not null,
    compatibility_hash char(64) not null,
    created_at timestamptz not null default now(),
    primary key (registry_id, version)
);

create table if not exists factor.operator_registry_versions (
    registry_id text not null,
    version text not null,
    operators_json jsonb not null,
    max_stack_depth integer not null check (max_stack_depth > 0),
    compatibility_hash char(64) not null,
    created_at timestamptz not null default now(),
    primary key (registry_id, version)
);

create table if not exists factor.search_profiles (
    search_profile_id uuid not null,
    revision integer not null check (revision > 0),
    tenant_id uuid not null references core.tenants(tenant_id),
    engine_id text not null,
    feature_registry_id text not null,
    feature_registry_version text not null,
    operator_registry_id text not null,
    operator_registry_version text not null,
    hyperparameters jsonb not null,
    cost_model jsonb not null,
    walk_forward_config jsonb not null,
    profile_hash char(64) not null,
    created_at timestamptz not null default now(),
    primary key (search_profile_id, revision),
    unique (tenant_id, profile_hash),
    foreign key (feature_registry_id, feature_registry_version)
        references factor.feature_registry_versions(registry_id, version),
    foreign key (operator_registry_id, operator_registry_version)
        references factor.operator_registry_versions(registry_id, version)
);

create table if not exists factor.factor_runs (
    factor_run_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    dataset_snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    search_profile_id uuid not null,
    search_profile_revision integer not null,
    engine_id text not null,
    state text not null check (state in ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    worker_ref text null,
    lease_until timestamptz null,
    checkpoint_artifact_id uuid null references core.artifacts(artifact_id),
    error jsonb null,
    started_at timestamptz null,
    finished_at timestamptz null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (tenant_id, idempotency_key),
    foreign key (search_profile_id, search_profile_revision)
        references factor.search_profiles(search_profile_id, revision)
);

create index if not exists idx_factor_runs_claim
    on factor.factor_runs (state, created_at) where state = 'PENDING';

create table if not exists factor.factor_run_events (
    factor_run_id uuid not null references factor.factor_runs(factor_run_id) on delete cascade,
    sequence bigint not null check (sequence > 0),
    event_id uuid not null unique,
    event_type text not null,
    payload jsonb not null default '{}'::jsonb,
    occurred_at timestamptz not null default now(),
    primary key (factor_run_id, sequence)
);

create table if not exists factor.factor_definitions (
    factor_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    canonical_name text not null,
    formula_hash char(64) not null,
    formula_tokens jsonb not null,
    formula_text text not null,
    family text not null,
    created_from_run_id uuid not null references factor.factor_runs(factor_run_id),
    created_at timestamptz not null default now(),
    unique (tenant_id, formula_hash)
);

create table if not exists factor.factor_revisions (
    factor_id uuid not null references factor.factor_definitions(factor_id),
    revision integer not null check (revision > 0),
    dataset_snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    search_profile_id uuid not null,
    search_profile_revision integer not null,
    state text not null check (state in ('DRAFT', 'VALIDATING', 'VALIDATED', 'PUBLISHED', 'REVOKED')),
    formula_tokens jsonb not null,
    metrics jsonb not null,
    validation_state text not null default 'NOT_RUN'
        check (validation_state in ('NOT_RUN', 'RUNNING', 'PASSED', 'FAILED')),
    published_at timestamptz null,
    revoked_at timestamptz null,
    created_at timestamptz not null default now(),
    primary key (factor_id, revision),
    foreign key (search_profile_id, search_profile_revision)
        references factor.search_profiles(search_profile_id, revision)
);

create table if not exists factor.factor_validation_reports (
    validation_id uuid primary key,
    factor_id uuid not null,
    factor_revision integer not null,
    dataset_snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    validator_engine text not null,
    metrics jsonb not null,
    passed boolean not null,
    report_artifact_id uuid not null references core.artifacts(artifact_id),
    report_hash char(64) not null,
    created_at timestamptz not null default now(),
    foreign key (factor_id, factor_revision) references factor.factor_revisions(factor_id, revision)
);

create table if not exists factor.factor_coefficients (
    factor_id uuid not null,
    factor_revision integer not null,
    coefficient_name text not null,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    coefficient_value numeric not null,
    standard_error numeric null,
    source_run_id uuid not null references factor.factor_runs(factor_run_id),
    created_at timestamptz not null default now(),
    primary key (factor_id, factor_revision, coefficient_name, effective_from),
    foreign key (factor_id, factor_revision) references factor.factor_revisions(factor_id, revision),
    check (effective_to is null or effective_to > effective_from)
);

create table if not exists factor.factor_publications (
    publication_id uuid primary key,
    factor_id uuid not null,
    factor_revision integer not null,
    channel text not null check (channel in ('RESEARCH', 'PAPER', 'LIVE')),
    state text not null check (state in ('PENDING', 'PUBLISHED', 'REVOKED')),
    approved_by uuid null references core.principals(principal_id),
    reason text null,
    approved_at timestamptz null,
    created_at timestamptz not null default now(),
    unique (factor_id, factor_revision, channel),
    foreign key (factor_id, factor_revision) references factor.factor_revisions(factor_id, revision)
);

create table if not exists factor.factor_signal_runs (
    signal_run_id uuid primary key,
    event_id uuid not null unique,
    factor_id uuid not null,
    factor_revision integer not null,
    instrument_id text not null references market.instruments(instrument_id),
    timeframe text not null,
    open_time timestamptz not null,
    bar_revision integer not null,
    dataset_snapshot_id uuid null references market.dataset_snapshots(snapshot_id),
    state text not null check (state in ('PENDING', 'SUCCEEDED', 'FAILED', 'SUPPRESSED')),
    reason text null,
    created_at timestamptz not null default now(),
    foreign key (factor_id, factor_revision) references factor.factor_revisions(factor_id, revision)
);

create table if not exists strategy.strategies (
    strategy_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    owner_principal_id uuid null references core.principals(principal_id),
    name text not null,
    state text not null check (state in ('DRAFT', 'ACTIVE', 'ARCHIVED')),
    current_revision integer null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create unique index if not exists uq_strategy_name_per_tenant
    on strategy.strategies (tenant_id, lower(name));

create table if not exists strategy.strategy_revisions (
    strategy_id uuid not null references strategy.strategies(strategy_id) on delete cascade,
    revision integer not null check (revision > 0),
    factor_id uuid not null,
    factor_revision integer not null,
    entry_rules jsonb not null,
    exit_rules jsonb not null,
    risk_profile_id uuid null,
    risk_profile_revision integer null,
    data_profile_id uuid not null references market.data_profiles(data_profile_id),
    state text not null check (state in ('DRAFT', 'VALIDATED', 'PUBLISHED', 'REVOKED')),
    revision_hash char(64) not null,
    created_at timestamptz not null default now(),
    primary key (strategy_id, revision),
    foreign key (factor_id, factor_revision) references factor.factor_revisions(factor_id, revision)
);

create table if not exists strategy.strategy_signal_runs (
    signal_run_id uuid primary key,
    event_id uuid not null unique,
    strategy_id uuid not null,
    strategy_revision integer not null,
    instrument_id text not null references market.instruments(instrument_id),
    timeframe text not null,
    open_time timestamptz not null,
    bar_revision integer not null,
    state text not null check (state in ('PENDING', 'SUCCEEDED', 'FAILED', 'SUPPRESSED')),
    reason text null,
    created_at timestamptz not null default now(),
    foreign key (strategy_id, strategy_revision) references strategy.strategy_revisions(strategy_id, revision)
);

create table if not exists strategy.strategy_publications (
    publication_id uuid primary key,
    strategy_id uuid not null,
    strategy_revision integer not null,
    channel text not null check (channel in ('RESEARCH', 'PAPER', 'LIVE')),
    state text not null check (state in ('PENDING', 'PUBLISHED', 'REVOKED')),
    approved_by uuid null references core.principals(principal_id),
    approved_at timestamptz null,
    created_at timestamptz not null default now(),
    unique (strategy_id, strategy_revision, channel),
    foreign key (strategy_id, strategy_revision) references strategy.strategy_revisions(strategy_id, revision)
);

create table if not exists backtest.backtest_profiles (
    backtest_profile_id uuid not null,
    revision integer not null check (revision > 0),
    tenant_id uuid not null references core.tenants(tenant_id),
    fill_policy jsonb not null,
    fee_model jsonb not null,
    slippage_model jsonb not null,
    calendar_policy jsonb not null,
    profile_hash char(64) not null,
    created_at timestamptz not null default now(),
    primary key (backtest_profile_id, revision),
    unique (tenant_id, profile_hash)
);

create table if not exists backtest.backtest_runs (
    backtest_run_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    idempotency_key text not null,
    resource_type text not null check (resource_type in ('FACTOR', 'STRATEGY')),
    resource_id uuid not null,
    resource_revision integer not null,
    dataset_snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    backtest_profile_id uuid not null,
    backtest_profile_revision integer not null,
    engine_id text not null,
    state text not null check (state in ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    summary_metrics jsonb null,
    error jsonb null,
    started_at timestamptz null,
    finished_at timestamptz null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (tenant_id, idempotency_key),
    foreign key (backtest_profile_id, backtest_profile_revision)
        references backtest.backtest_profiles(backtest_profile_id, revision)
);

create table if not exists backtest.backtest_run_events (
    backtest_run_id uuid not null references backtest.backtest_runs(backtest_run_id) on delete cascade,
    sequence bigint not null check (sequence > 0),
    event_id uuid not null unique,
    event_type text not null,
    payload jsonb not null default '{}'::jsonb,
    occurred_at timestamptz not null default now(),
    primary key (backtest_run_id, sequence)
);

create table if not exists backtest.backtest_reports (
    report_id uuid primary key,
    backtest_run_id uuid not null unique references backtest.backtest_runs(backtest_run_id) on delete cascade,
    summary_metrics jsonb not null,
    report_artifact_id uuid not null references core.artifacts(artifact_id),
    content_sha256 char(64) not null,
    created_at timestamptz not null default now()
);
