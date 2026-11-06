create table if not exists trading.paper_execution_scopes (
    account_id uuid not null references trading.accounts(account_id),
    instrument_id text not null references market.instruments(instrument_id),
    provider_id text not null,
    timeframe text not null check(timeframe='1d'),
    calendar_id text not null,
    calendar_version text not null,
    created_at timestamptz not null default now(),
    primary key(account_id,instrument_id),
    foreign key(calendar_id,calendar_version) references market.market_calendars(calendar_id,version)
);
create table if not exists trading.paper_market_bars (
    provider_id text not null,
    instrument_id text not null references market.instruments(instrument_id),
    timeframe text not null,
    open_time timestamptz not null,
    close_time timestamptz not null,
    trading_session date not null,
    revision integer not null check(revision>0),
    bar_hash char(64) not null,
    bar jsonb not null,
    created_at timestamptz not null default now(),
    primary key(provider_id,instrument_id,timeframe,open_time)
);
alter table trading.order_intents drop constraint if exists order_intents_source_type_check;
alter table trading.order_intents add constraint order_intents_source_type_check
    check(source_type in ('MANUAL','AGENT','STRATEGY','PROTECTION'));
-- Old matcher binaries select ACTIVE rules without checking the origin broker.
-- A separate active state protects new rules during application rollback.
alter table trading.protective_exit_rules drop constraint if exists protective_exit_rules_state_check;
alter table trading.protective_exit_rules add constraint protective_exit_rules_state_check
    check(state in ('ACTIVE','V1_ACTIVE','EXIT_PENDING','TRIGGERED','CANCELLED'));
