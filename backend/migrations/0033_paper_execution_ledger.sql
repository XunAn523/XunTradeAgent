-- Versioned storage broker keeps old matcher binaries away from new orders.
insert into trading.broker_definitions(broker_id,display_name,execution_mode,state)
values ('paper_cash_equity_v1','Versioned cash-equity Paper execution','PAPER','ENABLED')
on conflict(broker_id) do nothing;

create table if not exists trading.paper_execution_profiles (
    account_id uuid not null references trading.accounts(account_id),
    revision integer not null check(revision>0),
    rules jsonb not null check(jsonb_typeof(rules)='object'),
    state text not null check(state in ('ACTIVE','REVOKED')),
    created_at timestamptz not null default now(),
    primary key(account_id,revision)
);
create unique index if not exists idx_paper_active_execution_profile
    on trading.paper_execution_profiles(account_id) where state='ACTIVE';
insert into trading.paper_execution_profiles(account_id,revision,rules,state)
select account_id,1,'{"version":"cash-equity-execution-v1","market":"CN_MAIN_BOARD_DAILY","cash_precision":"0.01","price_tick":"0.01","quantity_step":"100","maximum_order_quantity":"1000000","maximum_volume_participation":"0.05","contract_multiplier":"1","settlement_sessions":1,"commission_rate":"0.0003","minimum_commission":"5","sell_tax_rate":"0.0005","slippage_bps":"5","initial_cash":"1000000","price_limit_rate":"0.10","annual_trading_sessions":252,"session_minutes":240,"fill_policy":"next-session-open-v1","protection_policy":"stop-first-no-same-bar-entry-exit-v1","fee_policy":"cumulative-order-minimum-v1","order_policy":"paper-gtc-residual-v1"}'::jsonb,'ACTIVE' from trading.accounts
where account_id='00000000-0000-0000-0000-000000000010' and broker_id='paper_simulator'
on conflict(account_id,revision) do nothing;

alter table trading.order_intents add column if not exists execution_profile_revision integer null;
alter table trading.order_intents add column if not exists execution_config jsonb null;
alter table trading.order_intents add column if not exists execution_config_hash char(64) null;
alter table trading.order_intents add column if not exists execution_context jsonb null;
alter table trading.order_intents add column if not exists execution_context_hash char(64) null;
do $$ begin
    if not exists(select 1 from pg_constraint where conrelid='trading.order_intents'::regclass and conname='paper_frozen_execution_profile') then
        alter table trading.order_intents add constraint paper_frozen_execution_profile
            foreign key(account_id,execution_profile_revision) references trading.paper_execution_profiles(account_id,revision);
        alter table trading.order_intents add constraint paper_frozen_execution_inputs check (
            (execution_profile_revision is null and execution_config is null and execution_config_hash is null
                and execution_context is null and execution_context_hash is null) or
            (execution_profile_revision is not null and execution_config is not null and execution_config_hash is not null
                and execution_context is not null and execution_context_hash is not null
                and execution_config_hash ~ '^[0-9a-f]{64}$' and execution_context_hash ~ '^[0-9a-f]{64}$'
                and jsonb_typeof(execution_config)='object' and jsonb_typeof(execution_context)='object'
                and execution_config ? 'version' and execution_config->>'version'='cash-equity-execution-v1'
                and execution_context ? 'version' and execution_context->>'version'='paper-execution-context-v1'));
    end if;
end $$;
alter table trading.position_lots add column if not exists execution_session date null;
alter table trading.position_lots add column if not exists execution_version text null;
alter table trading.fills add column if not exists execution_bar_open timestamptz null;
alter table trading.fills add column if not exists execution_at timestamptz null;
alter table trading.fills add column if not exists execution_timing text null check(execution_timing in ('OPEN','INTRABAR_UNORDERED'));

create table if not exists trading.paper_order_progress (
    order_id uuid primary key references trading.orders(order_id),
    filled_quantity numeric not null default 0 check(filled_quantity>=0),
    cumulative_notional numeric not null default 0 check(cumulative_notional>=0),
    cumulative_commission numeric not null default 0 check(cumulative_commission>=0),
    cumulative_tax numeric not null default 0 check(cumulative_tax>=0),
    updated_at timestamptz not null default now()
);
create table if not exists trading.paper_execution_decisions (
    order_id uuid not null references trading.orders(order_id),
    account_id uuid not null references trading.accounts(account_id),
    provider_id text not null,
    instrument_id text not null references market.instruments(instrument_id),
    timeframe text not null,
    open_time timestamptz not null,
    bar_revision integer not null check(bar_revision>0),
    bar_hash char(64) not null,
    fill_id uuid null references trading.fills(fill_id),
    filled_quantity numeric not null check(filled_quantity>=0),
    participation_limit numeric not null check(participation_limit>0 and participation_limit<=1),
    receipt_hash char(64) not null,
    receipt jsonb not null,
    created_at timestamptz not null default now(),
    primary key(order_id,provider_id,timeframe,open_time)
);
create index if not exists idx_paper_account_bar_decisions on trading.paper_execution_decisions
    (account_id,provider_id,instrument_id,timeframe,open_time);
create table if not exists trading.paper_position_clock (
    account_id uuid not null references trading.accounts(account_id),
    instrument_id text not null references market.instruments(instrument_id),
    last_open_time timestamptz not null,
    trading_session date not null,
    primary key(account_id,instrument_id)
);

-- Reconcile the historical seed with its already-recorded cash movements.
-- No balance is changed and no new cash is credited by the execution profile.
insert into trading.cash_ledger_entries(entry_id,account_id,currency,entry_type,amount,reference_type,reference_id,occurred_at)
select md5(b.account_id::text||':'||b.currency||':paper-opening')::uuid,b.account_id,b.currency,'OPENING_BALANCE',
    b.available_cash-coalesce((select sum(e.amount) from trading.cash_ledger_entries e
        where e.account_id=b.account_id and e.currency=b.currency),0),'ACCOUNT_OPENING',b.account_id::text,a.created_at
from trading.account_balances b join trading.accounts a using(account_id)
where a.broker_id='paper_simulator' and not exists(select 1 from trading.cash_ledger_entries e
    where e.account_id=b.account_id and e.currency=b.currency and e.reference_type='ACCOUNT_OPENING')
on conflict(account_id,reference_type,reference_id,entry_type) do nothing;

alter table trading.protective_exit_rules drop constraint if exists protective_exit_rules_state_check;
alter table trading.protective_exit_rules add constraint protective_exit_rules_state_check
    check(state in ('ACTIVE','EXIT_PENDING','TRIGGERED','CANCELLED'));
alter table trading.protective_exit_rules drop constraint if exists protective_exit_rules_triggered_by_check;
alter table trading.protective_exit_rules add constraint protective_exit_rules_triggered_by_check
    check(triggered_by in ('STOP_LOSS','TAKE_PROFIT','STOP_GAP','TAKE_PROFIT_GAP'));
