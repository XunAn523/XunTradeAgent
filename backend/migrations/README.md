# PostgreSQL migrations

M1 only creates data-hub reference data and query-audit tables. Market K-lines are intentionally excluded: live data stays in Redis TTL caches until the separately authorized M4 persistent-market-data phase.
