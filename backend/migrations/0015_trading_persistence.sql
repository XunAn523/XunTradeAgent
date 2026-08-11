create table if not exists trading.broker_definitions (
    broker_id text primary key,
    display_name text not null,
    execution_mode text not null check (execution_mode in ('PAPER', 'LIVE')),
    state text not null check (state in ('ENABLED', 'RESERVED', 'DISABLED')),
    secret_ref text null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table if not exists trading.broker_capability_versions (
    broker_id text not null references trading.broker_definitions(broker_id),
    capability_version text not null,
    asset_classes jsonb not null,
    capabilities jsonb not null,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    primary key (broker_id, capability_version),
    check (effective_to is null or effective_to > effective_from)
);

insert into trading.broker_definitions (broker_id, display_name, execution_mode, state)
values ('paper_simulator', 'Local Paper Broker', 'PAPER', 'ENABLED')
on conflict (broker_id) do nothing;

insert into trading.broker_capability_versions (
    broker_id, capability_version, asset_classes, capabilities, effective_from
) values (
    'paper_simulator', 'paper-v1',
    '["EQUITY", "FUTURE", "FX_SPOT", "FX_FORWARD"]'::jsonb,
    '{"market_orders": true, "limit_orders": true, "stop_loss": true, "take_profit": true, "positions": true}'::jsonb,
    now()
) on conflict (broker_id, capability_version) do nothing;

create table if not exists trading.accounts (
    account_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    principal_id uuid not null references core.principals(principal_id),
    broker_id text not null references trading.broker_definitions(broker_id),
    account_label text not null,
    base_currency char(3) not null,
    state text not null check (state in ('ACTIVE', 'SUSPENDED', 'ARCHIVED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (tenant_id, principal_id, broker_id, account_label)
);

insert into trading.accounts (
    account_id, tenant_id, principal_id, broker_id, account_label, base_currency, state
) values (
    '00000000-0000-0000-0000-000000000010',
    '00000000-0000-0000-0000-000000000001',
    '00000000-0000-0000-0000-000000000002',
    'paper_simulator', 'Local paper account', 'CNY', 'ACTIVE'
) on conflict (account_id) do nothing;

create table if not exists trading.risk_profiles (
    risk_profile_id uuid not null,
    revision integer not null check (revision > 0),
    tenant_id uuid not null references core.tenants(tenant_id),
    name text not null,
    rules jsonb not null,
    state text not null check (state in ('DRAFT', 'ACTIVE', 'REVOKED')),
    created_at timestamptz not null default now(),
    primary key (risk_profile_id, revision)
);

create table if not exists trading.order_intents (
    order_intent_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    account_id uuid not null references trading.accounts(account_id),
    client_order_id text not null,
    source_type text not null check (source_type in ('MANUAL', 'AGENT', 'STRATEGY')),
    source_id text null,
    instrument_id text not null references market.instruments(instrument_id),
    side text not null check (side in ('BUY', 'SELL')),
    order_type text not null check (order_type in ('MARKET', 'LIMIT')),
    quantity numeric not null check (quantity > 0),
    limit_price numeric null,
    stop_loss_price numeric null,
    take_profit_price numeric null,
    time_in_force text not null check (time_in_force in ('DAY', 'GTC')),
    quote_snapshot jsonb not null,
    data_profile_id uuid null references market.data_profiles(data_profile_id),
    risk_profile_id uuid null,
    risk_profile_revision integer null,
    state text not null check (state in ('PENDING', 'ACCEPTED', 'REJECTED', 'CANCELLED')),
    rejection_reason text null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (account_id, client_order_id),
    check (order_type <> 'LIMIT' or limit_price is not null),
    check (limit_price is null or limit_price > 0),
    check (stop_loss_price is null or stop_loss_price > 0),
    check (take_profit_price is null or take_profit_price > 0)
);

create table if not exists trading.orders (
    order_id uuid primary key,
    order_intent_id uuid not null unique references trading.order_intents(order_intent_id),
    broker_id text not null references trading.broker_definitions(broker_id),
    broker_order_id text null,
    status text not null check (status in ('ACCEPTED', 'PARTIALLY_FILLED', 'FILLED', 'REJECTED', 'CANCELLED')),
    submitted_at timestamptz not null,
    completed_at timestamptz null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (broker_id, broker_order_id)
);

create table if not exists trading.order_events (
    order_id uuid not null references trading.orders(order_id) on delete cascade,
    sequence bigint not null check (sequence > 0),
    event_id uuid not null unique,
    event_type text not null,
    payload jsonb not null default '{}'::jsonb,
    occurred_at timestamptz not null default now(),
    primary key (order_id, sequence)
);

create table if not exists trading.fills (
    fill_id uuid primary key,
    order_id uuid not null references trading.orders(order_id),
    instrument_id text not null references market.instruments(instrument_id),
    quantity numeric not null check (quantity > 0),
    price numeric not null check (price > 0),
    fee numeric not null default 0,
    currency char(3) not null,
    market_revision integer null,
    filled_at timestamptz not null,
    created_at timestamptz not null default now(),
    unique (order_id, filled_at, quantity, price)
);

create table if not exists trading.positions (
    account_id uuid not null references trading.accounts(account_id),
    instrument_id text not null references market.instruments(instrument_id),
    net_quantity numeric not null,
    average_open_price numeric null,
    realized_pnl numeric not null default 0,
    updated_at timestamptz not null default now(),
    primary key (account_id, instrument_id)
);

create table if not exists trading.position_lots (
    lot_id uuid primary key,
    account_id uuid not null references trading.accounts(account_id),
    instrument_id text not null references market.instruments(instrument_id),
    open_fill_id uuid not null references trading.fills(fill_id),
    remaining_quantity numeric not null check (remaining_quantity >= 0),
    open_price numeric not null,
    opened_at timestamptz not null,
    closed_at timestamptz null
);

create table if not exists trading.cash_ledger_entries (
    entry_id uuid primary key,
    account_id uuid not null references trading.accounts(account_id),
    currency char(3) not null,
    entry_type text not null,
    amount numeric not null,
    reference_type text not null,
    reference_id text not null,
    occurred_at timestamptz not null,
    created_at timestamptz not null default now(),
    unique (account_id, reference_type, reference_id, entry_type)
);

create table if not exists trading.account_balances (
    account_id uuid not null references trading.accounts(account_id),
    currency char(3) not null,
    available_cash numeric not null,
    reserved_cash numeric not null default 0,
    updated_at timestamptz not null default now(),
    primary key (account_id, currency)
);

insert into trading.account_balances (account_id, currency, available_cash)
values ('00000000-0000-0000-0000-000000000010', 'CNY', 1000000)
on conflict (account_id, currency) do nothing;

create table if not exists trading.paper_fill_policies (
    policy_id uuid not null,
    revision integer not null check (revision > 0),
    tenant_id uuid not null references core.tenants(tenant_id),
    rules jsonb not null,
    state text not null check (state in ('ACTIVE', 'REVOKED')),
    created_at timestamptz not null default now(),
    primary key (policy_id, revision)
);
