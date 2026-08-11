create table if not exists market.instruments (
    instrument_id text primary key,
    asset_class text not null,
    venue_id text not null,
    symbol text not null,
    display_name text not null,
    quote_currency char(3) not null,
    volume_unit text not null,
    state text not null default 'ACTIVE' check (state in ('ACTIVE', 'HALTED', 'DELISTED', 'EXPIRED')),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    unique (asset_class, venue_id, symbol)
);

insert into market.instruments (
    instrument_id, asset_class, venue_id, symbol, display_name, quote_currency, volume_unit, state, created_at, updated_at
)
select instrument_id, asset_class, venue_id, symbol, display_name, quote_currency, volume_unit, 'ACTIVE', created_at, now()
from public.instruments
on conflict (instrument_id) do update set
    asset_class = excluded.asset_class,
    venue_id = excluded.venue_id,
    symbol = excluded.symbol,
    display_name = excluded.display_name,
    quote_currency = excluded.quote_currency,
    volume_unit = excluded.volume_unit,
    updated_at = now();

create table if not exists market.symbol_mappings (
    mapping_id uuid primary key,
    provider_id text not null,
    provider_symbol text not null,
    provider_contract text null,
    instrument_id text not null references market.instruments(instrument_id),
    mapping_version text not null,
    mapping_reason text not null default 'CATALOG',
    effective_from timestamptz not null,
    effective_to timestamptz null,
    created_at timestamptz not null default now(),
    unique (provider_id, provider_symbol, mapping_version, effective_from),
    check (effective_to is null or effective_to > effective_from)
);

insert into market.symbol_mappings (
    mapping_id, provider_id, provider_symbol, provider_contract, instrument_id, mapping_version, effective_from, effective_to
)
select mapping_id, provider_id, provider_symbol, provider_contract, instrument_id, mapping_version, effective_from, effective_to
from public.symbol_mappings
on conflict (provider_id, provider_symbol, mapping_version, effective_from) do nothing;

create index if not exists idx_market_symbol_mapping_active
    on market.symbol_mappings (provider_id, provider_symbol, effective_from desc);

create table if not exists market.market_calendars (
    calendar_id text not null,
    version text not null,
    timezone text not null,
    source text not null default 'SYSTEM',
    session_template jsonb not null default '[]'::jsonb,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    created_at timestamptz not null default now(),
    primary key (calendar_id, version),
    check (effective_to is null or effective_to > effective_from)
);

insert into market.market_calendars (
    calendar_id, version, timezone, source, session_template, effective_from, effective_to
)
select calendar_id, version, timezone, 'LEGACY_PG', sessions, effective_from, effective_to
from public.market_calendars
on conflict (calendar_id, version) do nothing;

create table if not exists market.market_calendar_sessions (
    calendar_id text not null,
    calendar_version text not null,
    trading_date date not null,
    session_no smallint not null,
    open_at timestamptz null,
    close_at timestamptz null,
    is_trading_day boolean not null,
    breaks jsonb not null default '[]'::jsonb,
    primary key (calendar_id, calendar_version, trading_date, session_no),
    foreign key (calendar_id, calendar_version) references market.market_calendars(calendar_id, version),
    check (close_at is null or open_at is null or close_at > open_at)
);

create table if not exists market.instrument_trading_specs (
    instrument_id text not null references market.instruments(instrument_id),
    spec_version text not null,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    quantity_unit text not null,
    quantity_increment numeric not null default 1 check (quantity_increment > 0),
    min_quantity numeric not null default 1 check (min_quantity > 0),
    price_increment numeric not null check (price_increment > 0),
    contract_multiplier numeric not null default 1 check (contract_multiplier > 0),
    margin_currency char(3) null,
    market_calendar_id text not null,
    market_calendar_version text null,
    primary key (instrument_id, spec_version),
    check (effective_to is null or effective_to > effective_from)
);

insert into market.instrument_trading_specs (
    instrument_id, spec_version, effective_from, effective_to, quantity_unit,
    price_increment, market_calendar_id
)
select instrument_id, spec_version, effective_from, effective_to, quantity_unit,
       price_increment, market_calendar_id
from public.instrument_trading_specs
on conflict (instrument_id, spec_version) do nothing;

create table if not exists market.provider_definitions (
    provider_id text primary key,
    source_kind text not null,
    quality_tier text not null,
    secret_ref text null,
    state text not null default 'ENABLED' check (state in ('ENABLED', 'DISABLED', 'DEPRECATED')),
    owner text not null default 'SYSTEM',
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

insert into market.provider_definitions (provider_id, source_kind, quality_tier, state, updated_at)
select provider_id, source_kind, quality_tier,
       case when status = 'ENABLED' then 'ENABLED' else 'DISABLED' end,
       updated_at
from public.provider_capabilities
on conflict (provider_id) do update set
    source_kind = excluded.source_kind,
    quality_tier = excluded.quality_tier,
    state = excluded.state,
    updated_at = excluded.updated_at;

create table if not exists market.provider_capability_versions (
    provider_id text not null references market.provider_definitions(provider_id),
    capability_version text not null,
    asset_classes jsonb not null,
    native_timeframes jsonb not null,
    derived_timeframes jsonb not null default '[]'::jsonb,
    data_kinds jsonb not null,
    order_permission text not null default 'DISPLAY_ONLY',
    provider_schema_version text not null,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    created_at timestamptz not null default now(),
    primary key (provider_id, capability_version),
    check (effective_to is null or effective_to > effective_from)
);

insert into market.provider_capability_versions (
    provider_id, capability_version, asset_classes, native_timeframes,
    derived_timeframes, data_kinds, provider_schema_version, effective_from
)
select provider_id, provider_schema_version, '[]'::jsonb, native_timeframes,
       derived_timeframes, '["bars", "quote", "order_book"]'::jsonb,
       provider_schema_version, updated_at
from public.provider_capabilities
on conflict (provider_id, capability_version) do nothing;

create table if not exists market.data_profiles (
    data_profile_id uuid primary key,
    provider_id text not null references market.provider_definitions(provider_id),
    asset_class text not null,
    profile_version text not null,
    adjustment_policy text not null default 'RAW',
    continuous_contract_policy text null,
    price_basis text not null default 'LAST',
    quality_tier text not null,
    allow_research boolean not null default true,
    allow_paper boolean not null default false,
    allow_order_intent boolean not null default false,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    created_at timestamptz not null default now(),
    unique (provider_id, asset_class, profile_version),
    check (effective_to is null or effective_to > effective_from)
);

create table if not exists market.corporate_actions (
    action_id uuid primary key,
    instrument_id text not null references market.instruments(instrument_id),
    action_type text not null,
    ex_date date not null,
    ratio numeric null,
    cash_amount numeric null,
    currency char(3) null,
    source_version text not null,
    created_at timestamptz not null default now()
);

create table if not exists market.future_contracts (
    instrument_id text primary key references market.instruments(instrument_id),
    root_symbol text not null,
    delivery_month date not null,
    last_trade_at timestamptz null,
    settlement_at timestamptz null,
    underlying_id text null references market.instruments(instrument_id),
    created_at timestamptz not null default now()
);

create table if not exists market.continuous_contract_rules (
    rule_id uuid not null,
    revision integer not null check (revision > 0),
    root_symbol text not null,
    roll_rule text not null,
    adjustment_method text not null,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    created_at timestamptz not null default now(),
    primary key (rule_id, revision),
    check (effective_to is null or effective_to > effective_from)
);

create table if not exists market.ingestion_batches (
    batch_id uuid primary key,
    provider_id text not null references market.provider_definitions(provider_id),
    external_batch_key text not null,
    state text not null check (state in ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    raw_artifact_id uuid null references core.artifacts(artifact_id),
    schema_version text not null,
    record_count bigint not null default 0 check (record_count >= 0),
    started_at timestamptz not null,
    completed_at timestamptz null,
    error jsonb null,
    created_at timestamptz not null default now(),
    unique (provider_id, external_batch_key)
);

create table if not exists market.ingestion_watermarks (
    provider_id text not null references market.provider_definitions(provider_id),
    instrument_id text not null references market.instruments(instrument_id),
    timeframe text not null,
    last_open_time timestamptz null,
    last_revision integer null,
    last_event_id uuid null,
    updated_at timestamptz not null default now(),
    primary key (provider_id, instrument_id, timeframe)
);

create table if not exists market.data_quality_reports (
    report_id uuid primary key,
    batch_id uuid not null references market.ingestion_batches(batch_id),
    instrument_id text not null references market.instruments(instrument_id),
    timeframe text not null,
    quality_status text not null,
    missing_count integer not null default 0 check (missing_count >= 0),
    duplicate_count integer not null default 0 check (duplicate_count >= 0),
    report_artifact_id uuid null references core.artifacts(artifact_id),
    created_at timestamptz not null default now()
);

create table if not exists market.dataset_snapshots (
    snapshot_id uuid primary key,
    tenant_id uuid not null references core.tenants(tenant_id),
    data_profile_id uuid not null references market.data_profiles(data_profile_id),
    snapshot_hash char(64) not null unique,
    start_at timestamptz not null,
    end_at timestamptz not null,
    bar_count bigint not null check (bar_count > 0),
    high_watermark jsonb not null,
    parquet_artifact_id uuid not null references core.artifacts(artifact_id),
    quality_report_artifact_id uuid null references core.artifacts(artifact_id),
    state text not null check (state in ('CREATING', 'READY', 'FAILED', 'RETIRED')),
    created_at timestamptz not null default now(),
    check (end_at > start_at)
);

create table if not exists market.dataset_snapshot_members (
    snapshot_id uuid not null references market.dataset_snapshots(snapshot_id) on delete cascade,
    instrument_id text not null references market.instruments(instrument_id),
    timeframe text not null,
    first_open_time timestamptz not null,
    last_open_time timestamptz not null,
    bar_count bigint not null check (bar_count > 0),
    revision_boundary jsonb not null,
    primary key (snapshot_id, instrument_id, timeframe),
    check (last_open_time >= first_open_time)
);
