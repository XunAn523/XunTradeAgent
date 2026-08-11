-- A 2,000-bar A-share daily research snapshot spans roughly eight calendar
-- years.  Keep canonical bars for ten years; short-lived tick/L1 tables in
-- 001 retain their deliberately shorter operational TTLs.
ALTER TABLE market_data.canonical_bar_revisions_v1
    MODIFY TTL toDateTime(open_time) + INTERVAL 10 YEAR;
