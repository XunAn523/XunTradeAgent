-- Processing observations only for new fills; never fabricate historical latency.
create table if not exists trading.paper_fill_observations (
    fill_id uuid primary key references trading.fills(fill_id),
    tenant_id uuid not null references core.tenants(tenant_id),
    provider_id text not null,
    instrument_id text not null,
    timeframe text not null,
    bar_open_time timestamptz not null,
    bar_close_time timestamptz not null,
    recorded_at timestamptz not null default clock_timestamp(),
    check(bar_close_time>bar_open_time)
);
create index if not exists idx_paper_fill_observation_time on trading.paper_fill_observations(tenant_id,recorded_at desc);
