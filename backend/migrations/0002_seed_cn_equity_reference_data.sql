-- Reference data only. Do not add market-bar history tables to the on-demand MVP.

insert into instruments (
    instrument_id, asset_class, venue_id, symbol, display_name, quote_currency, volume_unit
) values
    ('EQUITY:CN.SSE:600519', 'EQUITY', 'CN.SSE', '600519', '贵州茅台', 'CNY', 'SHARE'),
    ('EQUITY:CN.SZSE:000001', 'EQUITY', 'CN.SZSE', '000001', '平安银行', 'CNY', 'SHARE')
on conflict (instrument_id) do update set
    asset_class = excluded.asset_class,
    venue_id = excluded.venue_id,
    symbol = excluded.symbol,
    display_name = excluded.display_name,
    quote_currency = excluded.quote_currency,
    volume_unit = excluded.volume_unit;

insert into symbol_mappings (
    mapping_id, provider_id, provider_symbol, provider_contract, instrument_id,
    mapping_version, effective_from, effective_to
) values
    ('00000000-0000-0000-0000-000000000001', 'eastmoney_public', '1.600519', null,
     'EQUITY:CN.SSE:600519', 'map-2026-08-01-1', timestamptz '2020-01-01 00:00:00+00', null),
    ('00000000-0000-0000-0000-000000000002', 'eastmoney_public', '0.000001', null,
     'EQUITY:CN.SZSE:000001', 'map-2026-08-01-1', timestamptz '2020-01-01 00:00:00+00', null)
on conflict (provider_id, provider_symbol, mapping_version, effective_from) do update set
    provider_contract = excluded.provider_contract,
    instrument_id = excluded.instrument_id,
    effective_to = excluded.effective_to;

insert into market_calendars (
    calendar_id, timezone, sessions, version, effective_from, effective_to
) values (
    'CN.EQUITY.REGULAR.V1',
    'Asia/Shanghai',
    '{"morning_open":"09:30","morning_close":"11:30","afternoon_open":"13:00","afternoon_close":"15:00"}'::jsonb,
    'cn-equity-regular-v1',
    timestamptz '2020-01-01 00:00:00+00',
    null
)
on conflict (calendar_id) do update set
    timezone = excluded.timezone,
    sessions = excluded.sessions,
    version = excluded.version,
    effective_from = excluded.effective_from,
    effective_to = excluded.effective_to;

insert into instrument_trading_specs (
    instrument_id, spec_version, effective_from, effective_to,
    quantity_unit, price_increment, market_calendar_id
) values
    ('EQUITY:CN.SSE:600519', 'cn-equity-v1', timestamptz '2020-01-01 00:00:00+00', null,
     'SHARE', 0.01, 'CN.EQUITY.REGULAR.V1'),
    ('EQUITY:CN.SZSE:000001', 'cn-equity-v1', timestamptz '2020-01-01 00:00:00+00', null,
     'SHARE', 0.01, 'CN.EQUITY.REGULAR.V1')
on conflict (instrument_id, spec_version) do update set
    effective_from = excluded.effective_from,
    effective_to = excluded.effective_to,
    quantity_unit = excluded.quantity_unit,
    price_increment = excluded.price_increment,
    market_calendar_id = excluded.market_calendar_id;

insert into provider_capabilities (
    provider_id, status, source_kind, quality_tier, provider_schema_version,
    native_timeframes, derived_timeframes
) values (
    'eastmoney_public',
    'ENABLED',
    'CRAWLER_HTTP',
    'DISPLAY_ONLY',
    'eastmoney-kline-v1',
    '["1m","5m","15m","30m","1h","1d","1month"]'::jsonb,
    '["4h"]'::jsonb
)
on conflict (provider_id) do update set
    status = excluded.status,
    source_kind = excluded.source_kind,
    quality_tier = excluded.quality_tier,
    provider_schema_version = excluded.provider_schema_version,
    native_timeframes = excluded.native_timeframes,
    derived_timeframes = excluded.derived_timeframes,
    updated_at = now();
