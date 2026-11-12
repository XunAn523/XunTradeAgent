CREATE TABLE IF NOT EXISTS research_data.series_points_v2 (
    tenant_id UUID,
    projection_id UUID,
    series LowCardinality(String),
    ordinal UInt32,
    effective_at Nullable(DateTime64(6, 'UTC')),
    point_hash FixedString(64),
    payload String,
    ingested_at DateTime64(6, 'UTC')
) ENGINE = MergeTree
PARTITION BY toYYYYMM(ingested_at)
ORDER BY (tenant_id, projection_id, series, ordinal, point_hash);

CREATE VIEW IF NOT EXISTS research_data.series_points_latest_v2 AS
SELECT tenant_id, projection_id, series, ordinal, any(effective_at) AS effective_at,
       point_hash, any(payload) AS payload
FROM research_data.series_points_v2
GROUP BY tenant_id, projection_id, series, ordinal, point_hash;

CREATE TABLE IF NOT EXISTS market_data.trade_prints_v1 (
    event_id UUID, tenant_id UUID, provider_id LowCardinality(String), instrument_id String,
    observed_at DateTime64(6, 'UTC'), sequence UInt32, price Decimal(24,10),
    quantity Nullable(Decimal(28,10)), side LowCardinality(String), source_hash FixedString(64),
    ingested_at DateTime64(6, 'UTC')
) ENGINE = MergeTree
PARTITION BY toYYYYMMDD(observed_at)
ORDER BY (tenant_id, provider_id, instrument_id, observed_at, sequence, event_id);

ALTER TABLE market_data.market_quality_facts_v1 MODIFY COLUMN missing_count Nullable(UInt32);
ALTER TABLE market_data.market_quality_facts_v1 MODIFY COLUMN duplicate_count Nullable(UInt32);
ALTER TABLE market_data.order_book_l1_snapshots_v1 MODIFY COLUMN bids Array(Tuple(price Decimal(24,10), size Nullable(Decimal(28,10))));
ALTER TABLE market_data.order_book_l1_snapshots_v1 MODIFY COLUMN asks Array(Tuple(price Decimal(24,10), size Nullable(Decimal(28,10))));
ALTER TABLE research_data.factor_value_points_v1 MODIFY COLUMN target_exposure Nullable(Float64);
ALTER TABLE research_data.factor_search_metrics_v1 MODIFY COLUMN sharpe Nullable(Float64);
ALTER TABLE research_data.factor_search_metrics_v1 MODIFY COLUMN max_drawdown Nullable(Float64);
ALTER TABLE research_data.factor_search_metrics_v1 MODIFY COLUMN turnover Nullable(Float64);
ALTER TABLE research_data.backtest_equity_curve_points_v1 MODIFY COLUMN drawdown Nullable(Float64);
ALTER TABLE research_data.backtest_equity_curve_points_v1 MODIFY COLUMN exposure Nullable(Float64);
ALTER TABLE research_data.backtest_equity_curve_points_v1 ADD COLUMN IF NOT EXISTS curve_index UInt32 DEFAULT 0;
ALTER TABLE research_data.backtest_equity_curve_points_v1 ADD COLUMN IF NOT EXISTS valuation_phase LowCardinality(String) DEFAULT 'UNKNOWN';
ALTER TABLE research_data.backtest_equity_curve_points_v1 ADD COLUMN IF NOT EXISTS observed_at Nullable(DateTime64(6, 'UTC'));
ALTER TABLE research_data.strategy_signal_points_v1 MODIFY COLUMN target_exposure Nullable(Float64);

-- Retry-safe query views; append-only physical deliveries remain available for audit.
CREATE VIEW IF NOT EXISTS market_data.quote_ticks_logical_v1 AS
SELECT DISTINCT * EXCEPT (ingested_at) FROM market_data.quote_ticks_v1;

CREATE VIEW IF NOT EXISTS market_data.order_book_l1_snapshots_logical_v1 AS
SELECT DISTINCT * EXCEPT (ingested_at) FROM market_data.order_book_l1_snapshots_v1;

CREATE VIEW IF NOT EXISTS market_data.trade_prints_logical_v1 AS
SELECT DISTINCT * EXCEPT (ingested_at) FROM market_data.trade_prints_v1;

CREATE VIEW IF NOT EXISTS research_data.factor_value_points_logical_v1 AS
SELECT DISTINCT * EXCEPT (ingested_at) FROM research_data.factor_value_points_v1;

CREATE VIEW IF NOT EXISTS research_data.strategy_signal_points_logical_v1 AS
SELECT DISTINCT * EXCEPT (ingested_at) FROM research_data.strategy_signal_points_v1;

CREATE VIEW IF NOT EXISTS research_data.factor_search_metrics_logical_v1 AS
SELECT DISTINCT * FROM research_data.factor_search_metrics_v1;

CREATE VIEW IF NOT EXISTS research_data.backtest_equity_curve_points_logical_v1 AS
SELECT DISTINCT * EXCEPT (ingested_at) FROM research_data.backtest_equity_curve_points_v1;

CREATE VIEW IF NOT EXISTS research_data.backtest_trade_points_logical_v1 AS
SELECT DISTINCT * EXCEPT (ingested_at) FROM research_data.backtest_trade_points_v1;

CREATE VIEW IF NOT EXISTS trading_analytics.order_lifecycle_facts_logical_v1 AS
SELECT DISTINCT * EXCEPT (ingested_at) FROM trading_analytics.order_lifecycle_facts_v1;

CREATE VIEW IF NOT EXISTS market_data.market_quality_facts_logical_v1 AS
SELECT DISTINCT * FROM market_data.market_quality_facts_v1;
