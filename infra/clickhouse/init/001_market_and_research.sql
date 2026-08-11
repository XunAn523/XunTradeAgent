-- Append-only market and analytical facts. PostgreSQL remains authoritative for
-- commands and lifecycle state; these tables are only query projections.

CREATE DATABASE IF NOT EXISTS market_data;
CREATE DATABASE IF NOT EXISTS research_data;
CREATE DATABASE IF NOT EXISTS trading_analytics;

CREATE TABLE IF NOT EXISTS market_data.canonical_bar_revisions_v1 (
    event_id UUID,
    schema_version UInt16,
    tenant_id UUID,
    provider_id LowCardinality(String),
    provider_schema_version String,
    mapping_version String,
    transformer_version String,
    instrument_id String,
    asset_class LowCardinality(String),
    timeframe LowCardinality(String),
    open_time DateTime64(3, 'UTC'),
    close_time DateTime64(3, 'UTC'),
    revision UInt32,
    open Decimal(24, 10),
    high Decimal(24, 10),
    low Decimal(24, 10),
    close Decimal(24, 10),
    volume Nullable(Decimal(28, 10)),
    turnover Nullable(Decimal(28, 10)),
    price_currency FixedString(3),
    price_basis LowCardinality(String),
    volume_unit LowCardinality(String),
    is_closed UInt8,
    quality_status LowCardinality(String),
    source_hash FixedString(64),
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY (asset_class, toYYYYMM(open_time))
ORDER BY (instrument_id, timeframe, open_time, revision, event_id)
TTL toDateTime(open_time) + INTERVAL 5 YEAR;

CREATE VIEW IF NOT EXISTS market_data.canonical_bar_latest_v1 AS
SELECT
    instrument_id,
    timeframe,
    open_time,
    argMax(close_time, revision) AS close_time,
    max(revision) AS latest_revision,
    argMax(event_id, revision) AS event_id,
    argMax(schema_version, revision) AS schema_version,
    argMax(tenant_id, revision) AS tenant_id,
    argMax(provider_id, revision) AS provider_id,
    argMax(provider_schema_version, revision) AS provider_schema_version,
    argMax(mapping_version, revision) AS mapping_version,
    argMax(transformer_version, revision) AS transformer_version,
    argMax(asset_class, revision) AS asset_class,
    argMax(open, revision) AS open,
    argMax(high, revision) AS high,
    argMax(low, revision) AS low,
    argMax(close, revision) AS close,
    argMax(volume, revision) AS volume,
    argMax(turnover, revision) AS turnover,
    argMax(price_currency, revision) AS price_currency,
    argMax(price_basis, revision) AS price_basis,
    argMax(volume_unit, revision) AS volume_unit,
    argMax(is_closed, revision) AS is_closed,
    argMax(quality_status, revision) AS quality_status,
    argMax(source_hash, revision) AS source_hash,
    max(ingested_at) AS ingested_at
FROM market_data.canonical_bar_revisions_v1
GROUP BY instrument_id, timeframe, open_time;

CREATE TABLE IF NOT EXISTS market_data.quote_ticks_v1 (
    event_id UUID,
    schema_version UInt16,
    tenant_id UUID,
    provider_id LowCardinality(String),
    instrument_id String,
    asset_class LowCardinality(String),
    observed_at DateTime64(3, 'UTC'),
    last_price Nullable(Decimal(24, 10)),
    bid_price Nullable(Decimal(24, 10)),
    ask_price Nullable(Decimal(24, 10)),
    bid_size Nullable(Decimal(28, 10)),
    ask_size Nullable(Decimal(28, 10)),
    turnover Nullable(Decimal(28, 10)),
    source_hash FixedString(64),
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY (asset_class, toYYYYMMDD(observed_at))
ORDER BY (instrument_id, observed_at, event_id)
TTL toDateTime(observed_at) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS market_data.order_book_l1_snapshots_v1 (
    event_id UUID,
    schema_version UInt16,
    tenant_id UUID,
    provider_id LowCardinality(String),
    instrument_id String,
    asset_class LowCardinality(String),
    observed_at DateTime64(3, 'UTC'),
    bids Array(Tuple(price Decimal(24, 10), size Decimal(28, 10))),
    asks Array(Tuple(price Decimal(24, 10), size Decimal(28, 10))),
    market_status LowCardinality(String),
    source_hash FixedString(64),
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY (asset_class, toYYYYMMDD(observed_at))
ORDER BY (instrument_id, observed_at, event_id)
TTL toDateTime(observed_at) + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS market_data.market_quality_facts_v1 (
    event_id UUID,
    provider_id LowCardinality(String),
    instrument_id String,
    timeframe LowCardinality(String),
    quality_status LowCardinality(String),
    missing_count UInt32,
    duplicate_count UInt32,
    observed_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(observed_at)
ORDER BY (provider_id, instrument_id, timeframe, observed_at, event_id);

CREATE TABLE IF NOT EXISTS research_data.factor_value_points_v1 (
    event_id UUID,
    tenant_id UUID,
    factor_id UUID,
    factor_revision UInt32,
    dataset_snapshot_id UUID,
    instrument_id String,
    open_time DateTime64(3, 'UTC'),
    factor_value Float64,
    target_exposure Float64,
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(open_time)
ORDER BY (factor_id, factor_revision, instrument_id, open_time, event_id);

CREATE TABLE IF NOT EXISTS research_data.strategy_signal_points_v1 (
    event_id UUID,
    tenant_id UUID,
    strategy_id UUID,
    strategy_revision UInt32,
    instrument_id String,
    open_time DateTime64(3, 'UTC'),
    signal LowCardinality(String),
    target_exposure Float64,
    reason String,
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(open_time)
ORDER BY (strategy_id, strategy_revision, instrument_id, open_time, event_id);

CREATE TABLE IF NOT EXISTS research_data.factor_search_metrics_v1 (
    event_id UUID,
    factor_run_id UUID,
    candidate_rank UInt32,
    formula_hash FixedString(64),
    sharpe Float64,
    max_drawdown Float64,
    turnover Float64,
    measured_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(measured_at)
ORDER BY (factor_run_id, candidate_rank, event_id);

CREATE TABLE IF NOT EXISTS research_data.backtest_equity_curve_points_v1 (
    event_id UUID,
    backtest_run_id UUID,
    open_time DateTime64(3, 'UTC'),
    equity Float64,
    drawdown Float64,
    exposure Float64,
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(open_time)
ORDER BY (backtest_run_id, open_time, event_id);

CREATE TABLE IF NOT EXISTS research_data.backtest_trade_points_v1 (
    event_id UUID,
    backtest_run_id UUID,
    instrument_id String,
    open_time DateTime64(3, 'UTC'),
    side LowCardinality(String),
    quantity Float64,
    price Float64,
    pnl Nullable(Float64),
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(open_time)
ORDER BY (backtest_run_id, open_time, event_id);

CREATE TABLE IF NOT EXISTS trading_analytics.order_lifecycle_facts_v1 (
    event_id UUID,
    tenant_id UUID,
    order_id UUID,
    account_id UUID,
    event_type LowCardinality(String),
    state LowCardinality(String),
    occurred_at DateTime64(3, 'UTC'),
    payload String,
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (order_id, occurred_at, event_id)
TTL toDateTime(occurred_at) + INTERVAL 7 YEAR;
