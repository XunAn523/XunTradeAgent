-- Keep providers independent when multiple crawlers observe the same bar.
CREATE OR REPLACE VIEW market_data.canonical_bar_latest_v1 AS
SELECT
    instrument_id,
    timeframe,
    open_time,
    argMax(close_time, (revision, ingested_at)) AS close_time,
    max(revision) AS latest_revision,
    argMax(event_id, (revision, ingested_at)) AS event_id,
    argMax(schema_version, (revision, ingested_at)) AS schema_version,
    tenant_id,
    provider_id,
    argMax(provider_schema_version, (revision, ingested_at)) AS provider_schema_version,
    argMax(mapping_version, (revision, ingested_at)) AS mapping_version,
    argMax(transformer_version, (revision, ingested_at)) AS transformer_version,
    argMax(asset_class, (revision, ingested_at)) AS asset_class,
    argMax(open, (revision, ingested_at)) AS open,
    argMax(high, (revision, ingested_at)) AS high,
    argMax(low, (revision, ingested_at)) AS low,
    argMax(close, (revision, ingested_at)) AS close,
    tupleElement(argMax(tuple(volume), (revision, ingested_at)), 1) AS volume,
    tupleElement(argMax(tuple(turnover), (revision, ingested_at)), 1) AS turnover,
    argMax(price_currency, (revision, ingested_at)) AS price_currency,
    argMax(price_basis, (revision, ingested_at)) AS price_basis,
    argMax(volume_unit, (revision, ingested_at)) AS volume_unit,
    argMax(is_closed, (revision, ingested_at)) AS is_closed,
    argMax(quality_status, (revision, ingested_at)) AS quality_status,
    argMax(source_hash, (revision, ingested_at)) AS source_hash,
    max(ingested_at) AS last_ingested_at
FROM market_data.canonical_bar_revisions_v1
GROUP BY tenant_id, provider_id, instrument_id, timeframe, open_time;

-- Overlapping public pages create different delivery IDs for identical prints.
-- Preserve sequence, source, side and corrections. Never delete the audit rows.
CREATE OR REPLACE VIEW market_data.trade_prints_logical_v1 AS
SELECT min(event_id) AS event_id, tenant_id, provider_id, instrument_id,
       observed_at, sequence, price, quantity, side, source_hash
FROM market_data.trade_prints_v1
GROUP BY tenant_id, provider_id, instrument_id, observed_at, sequence, price, quantity, side, source_hash;
