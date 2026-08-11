-- Paper matching additions are append-only so existing submitted orders remain auditable.

alter table trading.position_lots
    add column if not exists side text null check (side in ('BUY', 'SELL'));

create table if not exists trading.protective_exit_rules (
    protective_exit_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    account_id uuid not null references trading.accounts(account_id),
    instrument_id text not null references market.instruments(instrument_id),
    origin_order_id uuid not null unique references trading.orders(order_id),
    entry_side text not null check (entry_side in ('BUY', 'SELL')),
    remaining_quantity numeric not null check (remaining_quantity > 0),
    stop_loss_price numeric null check (stop_loss_price > 0),
    take_profit_price numeric null check (take_profit_price > 0),
    state text not null check (state in ('ACTIVE', 'TRIGGERED', 'CANCELLED')),
    triggered_by text null check (triggered_by in ('STOP_LOSS', 'TAKE_PROFIT')),
    exit_order_id uuid null references trading.orders(order_id),
    created_at timestamptz not null default now(),
    triggered_at timestamptz null,
    check (stop_loss_price is not null or take_profit_price is not null)
);

create index if not exists idx_trading_protective_exits_active
    on trading.protective_exit_rules (instrument_id, state, created_at)
    where state = 'ACTIVE';
