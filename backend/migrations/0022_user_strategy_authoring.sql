-- User-authored XSDL strategy programs and broker connection catalog.
-- Existing factor-derived strategies stay readable in their original tables;
-- this schema is the authority for all newly authored strategies.

create table if not exists strategy.user_strategy_drafts (
    strategy_id uuid primary key references strategy.strategies(strategy_id) on delete cascade,
    source_format text not null check (source_format in ('JSON')),
    source_text text not null default '',
    canonical_definition jsonb null,
    validation_state text not null default 'DRAFT'
        check (validation_state in ('DRAFT', 'VALIDATED', 'INVALID')),
    validation_errors jsonb not null default '[]'::jsonb,
    validation_hash char(64) null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table if not exists strategy.user_strategy_revisions (
    strategy_id uuid not null references strategy.strategies(strategy_id) on delete cascade,
    revision integer not null check (revision > 0),
    source_format text not null check (source_format in ('JSON')),
    source_text text not null,
    canonical_definition jsonb not null,
    compiler_id text not null default 'xsdl_compiler',
    compiler_version text not null default 'xsdl.v1',
    validation_hash char(64) not null,
    revision_hash char(64) not null,
    state text not null check (state in ('PUBLISHED', 'REVOKED')),
    created_at timestamptz not null default now(),
    primary key (strategy_id, revision)
);

create table if not exists strategy.user_strategy_execution_bindings (
    binding_id uuid primary key,
    strategy_id uuid not null,
    strategy_revision integer not null,
    channel text not null check (channel in ('RESEARCH', 'PAPER', 'LIVE')),
    connection_id text null,
    account_binding_id text null,
    state text not null check (state in ('PENDING', 'VALID', 'REVOKED')),
    route_preview jsonb not null default '{}'::jsonb,
    approved_at timestamptz null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (strategy_id, strategy_revision, channel),
    foreign key (strategy_id, strategy_revision)
        references strategy.user_strategy_revisions(strategy_id, revision)
);

create table if not exists trading.broker_connections (
    connection_id text primary key,
    broker_id text null,
    broker_kind text not null,
    display_name text not null,
    execution_mode text not null check (execution_mode in ('PAPER', 'LIVE')),
    state text not null check (state in ('ENABLED', 'RESERVED', 'DISABLED')),
    secret_ref text null,
    config_public jsonb not null default '{}'::jsonb,
    capability_snapshot jsonb not null default '{}'::jsonb,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table if not exists trading.account_bindings (
    account_binding_id text primary key,
    connection_id text not null references trading.broker_connections(connection_id) on delete cascade,
    account_alias text not null,
    account_ref text null,
    asset_scope jsonb not null default '[]'::jsonb,
    state text not null check (state in ('ENABLED', 'RESERVED', 'DISABLED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (connection_id, account_alias)
);

insert into trading.broker_connections (
    connection_id, broker_id, broker_kind, display_name, execution_mode, state, config_public, capability_snapshot
) values (
    'paper_local', 'paper_simulator', 'paper_simulator', '本地 Paper Broker', 'PAPER', 'ENABLED',
    '{"connection_required":false}'::jsonb,
    '{"supports_market_orders":true,"supports_limit_orders":true,"supports_stop_loss":true,"supports_take_profit":true}'::jsonb
) on conflict (connection_id) do nothing;

insert into trading.account_bindings (
    account_binding_id, connection_id, account_alias, account_ref, asset_scope, state
) values (
    'paper_default', 'paper_local', 'Paper 默认账户', 'local-paper', '[]'::jsonb, 'ENABLED'
) on conflict (account_binding_id) do nothing;
