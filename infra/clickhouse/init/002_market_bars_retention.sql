-- A 2,000-bar A-share daily research snapshot spans roughly eight calendar
-- years.  Keep canonical bars for ten years; short-lived tick/L1 tables in
-- 001 retain their deliberately shorter operational TTLs.
-- The authorised A-share archive used by AlphaMaster needs at least 3,000
-- closed daily bars.  At the current history boundary that exceeds ten years,
-- so retain canonical bars for fifteen years; short-lived ticks and L1 data
-- keep their independent, shorter TTLs in the base DDL.
ALTER TABLE market_data.canonical_bar_revisions_v1
    MODIFY TTL toDateTime(open_time) + INTERVAL 15 YEAR;
