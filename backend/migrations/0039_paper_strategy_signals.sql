create table if not exists strategy.paper_signal_runs (
    signal_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    binding_id uuid not null references strategy.paper_execution_bindings(binding_id),
    strategy_id uuid not null,
    strategy_revision integer not null,
    dataset_snapshot_id uuid not null references market.dataset_snapshots(snapshot_id),
    provider_id text not null,
    instrument_id text not null,
    timeframe text not null check(timeframe='1d'),
    open_time timestamptz not null,
    bar_revision integer not null check(bar_revision>0),
    bar_hash char(64) not null,
    input_hash char(64) not null,
    result_hash char(64) not null,
    input_json jsonb not null,
    result_json jsonb not null,
    state text not null check(state in ('SUCCEEDED','UNAVAILABLE','BLOCKED','FAILED')),
    order_id uuid null unique references trading.orders(order_id),
    processed_at timestamptz not null default clock_timestamp(),
    unique(binding_id,provider_id,instrument_id,timeframe,open_time),
    foreign key(strategy_id,strategy_revision) references strategy.user_strategy_revisions(strategy_id,revision)
);
create index if not exists idx_paper_signal_observation on strategy.paper_signal_runs(tenant_id,processed_at desc);
create index if not exists idx_paper_signal_binding_history on strategy.paper_signal_runs(tenant_id,binding_id,processed_at desc);
alter table core.worker_heartbeats add column if not exists capabilities_json jsonb not null default '{}'::jsonb;
