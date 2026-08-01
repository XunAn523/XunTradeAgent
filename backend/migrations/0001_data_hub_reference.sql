-- M1 reference data only. There is intentionally no persistent market-bars table.

create table if not exists instruments (
    instrument_id text primary key,
    asset_class text not null,
    venue_id text not null,
    symbol text not null,
    display_name text not null,
    quote_currency char(3) not null,
    volume_unit text not null,
    created_at timestamptz not null default now()
);

create table if not exists symbol_mappings (
    mapping_id uuid primary key,
    provider_id text not null,
    provider_symbol text not null,
    provider_contract text null,
    instrument_id text not null references instruments(instrument_id),
    mapping_version text not null,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    unique (provider_id, provider_symbol, mapping_version, effective_from)
);

create index if not exists idx_symbol_mappings_active
    on symbol_mappings (provider_id, provider_symbol, effective_from desc);

create table if not exists market_calendars (
    calendar_id text primary key,
    timezone text not null,
    sessions jsonb not null,
    version text not null,
    effective_from timestamptz not null,
    effective_to timestamptz null
);

create table if not exists instrument_trading_specs (
    instrument_id text not null references instruments(instrument_id),
    spec_version text not null,
    effective_from timestamptz not null,
    effective_to timestamptz null,
    quantity_unit text not null,
    price_increment numeric not null,
    market_calendar_id text not null references market_calendars(calendar_id),
    primary key (instrument_id, spec_version)
);

create table if not exists provider_capabilities (
    provider_id text primary key,
    status text not null,
    source_kind text not null,
    quality_tier text not null,
    provider_schema_version text not null,
    native_timeframes jsonb not null,
    derived_timeframes jsonb not null,
    updated_at timestamptz not null default now()
);

create table if not exists market_query_audits (
    audit_id uuid primary key,
    provider_id text not null,
    instrument_id text not null,
    timeframe text not null,
    cache_status text not null,
    result_code text not null,
    duration_ms integer not null,
    created_at timestamptz not null default now()
);
