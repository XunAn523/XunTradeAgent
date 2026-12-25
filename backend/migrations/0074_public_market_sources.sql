-- The collector can run before a research snapshot creates a data profile.
-- Register only the reviewed crawlers. Never re-enable an operator-disabled source.
insert into market.provider_definitions(provider_id,source_kind,quality_tier)
values ('eastmoney_public','CRAWLER_HTTP','DISPLAY_ONLY'),
       ('tencent_cn_public','CRAWLER_HTTP','DISPLAY_ONLY'),
       ('tencent_us_public','CRAWLER_HTTP','DISPLAY_ONLY'),
       ('sina_public','CRAWLER_HTTP','DISPLAY_ONLY')
on conflict (provider_id) do nothing;
