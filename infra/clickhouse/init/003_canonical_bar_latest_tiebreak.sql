-- A replay can legitimately re-deliver the same canonical revision.  The
-- revision is the business ordering key and ingestion time is its deterministic
-- transport tie-breaker, so a stale physical projection can never win a read.

CREATE OR REPLACE VIEW market_data.canonical_bar_latest_v1 AS
SELECT
    instrument_id,
    timeframe,
    open_time,
    argMax(close_time, (revision, ingested_at)) AS close_time,
    max(revision) AS latest_revision,
    argMax(event_id, (revision, ingested_at)) AS event_id,
    argMax(schema_version, (revision, ingested_at)) AS schema_version,
    argMax(tenant_id, (revision, ingested_at)) AS tenant_id,
    argMax(provider_id, (revision, ingested_at)) AS provider_id,
    argMax(provider_schema_version, (revision, ingested_at)) AS provider_schema_version,
    argMax(mapping_version, (revision, ingested_at)) AS mapping_version,
    argMax(transformer_version, (revision, ingested_at)) AS transformer_version,
    argMax(asset_class, (revision, ingested_at)) AS asset_class,
    argMax(open, (revision, ingested_at)) AS open,
    argMax(high, (revision, ingested_at)) AS high,
    argMax(low, (revision, ingested_at)) AS low,
    argMax(close, (revision, ingested_at)) AS close,
    argMax(volume, (revision, ingested_at)) AS volume,
    argMax(turnover, (revision, ingested_at)) AS turnover,
    argMax(price_currency, (revision, ingested_at)) AS price_currency,
    argMax(price_basis, (revision, ingested_at)) AS price_basis,
    argMax(volume_unit, (revision, ingested_at)) AS volume_unit,
    argMax(is_closed, (revision, ingested_at)) AS is_closed,
    argMax(quality_status, (revision, ingested_at)) AS quality_status,
    argMax(source_hash, (revision, ingested_at)) AS source_hash,
    max(ingested_at) AS last_ingested_at
FROM market_data.canonical_bar_revisions_v1
GROUP BY instrument_id, timeframe, open_time;
