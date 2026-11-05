alter table market.data_profiles add column if not exists allow_observe boolean not null default false;
alter table market.data_profiles add column if not exists policy_version text not null default 'legacy';
alter table market.data_profiles add column if not exists review_state text not null default 'PENDING'
    check (review_state in ('PENDING','APPROVED'));

-- Known sources retain their existing restrictive flags. Unknown permissions
-- require review; no historical report, snapshot or profile is removed.
update market.data_profiles set allow_observe=true, policy_version='data-use-v1', review_state='APPROVED'
where policy_version='legacy' and provider_id in ('eastmoney_public','tencent_us_public','sina_public','parquet_replay');

alter table market.dataset_snapshots add column if not exists provenance jsonb null;
comment on column market.dataset_snapshots.provenance is
    'Immutable v2 provenance and frozen use grant; null identifies legacy snapshots, readable but not authorized for new execution.';
