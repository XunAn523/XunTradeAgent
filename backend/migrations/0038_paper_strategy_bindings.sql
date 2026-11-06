-- Explicit opt-in, separate from the pre-existing route preview bindings.
create table if not exists strategy.paper_execution_bindings (
    binding_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    route_binding_id uuid not null unique references strategy.user_strategy_execution_bindings(binding_id),
    strategy_id uuid not null,
    strategy_revision integer not null,
    revision_hash char(64) not null,
    definition_hash char(64) not null,
    account_id uuid not null references trading.accounts(account_id),
    provider_id text not null,
    instrument_id text not null,
    timeframe text not null check(timeframe='1d'),
    seed_snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    seed_snapshot_hash char(64) not null,
    source_proof jsonb not null,
    factor_proofs jsonb not null,
    history_limit integer not null default 10000 check(history_limit=10000),
    state text not null check(state in ('ACTIVE','PAUSED')),
    effective_from timestamptz not null default clock_timestamp(),
    created_at timestamptz not null default clock_timestamp(),
    updated_at timestamptz not null default clock_timestamp(),
    unique(tenant_id,strategy_id,strategy_revision),
    foreign key(strategy_id,strategy_revision) references strategy.user_strategy_revisions(strategy_id,revision)
);
create unique index if not exists idx_paper_one_active_account_binding
    on strategy.paper_execution_bindings(account_id) where state='ACTIVE';
create index if not exists idx_paper_active_stream_bindings
    on strategy.paper_execution_bindings(tenant_id,provider_id,instrument_id,timeframe) where state='ACTIVE';
create table if not exists strategy.paper_route_commands (
    tenant_id uuid not null references core.tenants(tenant_id),
    request_key text not null,
    request_hash char(64) not null,
    response_json jsonb not null,
    created_at timestamptz not null default clock_timestamp(),
    primary key(tenant_id,request_key)
);
