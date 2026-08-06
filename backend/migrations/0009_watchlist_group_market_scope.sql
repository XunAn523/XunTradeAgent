-- A canonical asset class alone cannot distinguish A shares from US equities.
-- Persist a provider-neutral first-level market scope for each custom board.

alter table local_watchlist_groups
    add column if not exists market_scope text null;

-- Classify legacy boards only if all current members resolve to one market scope.
-- Empty or mixed boards intentionally remain null for backward-compatible display.
with classified as (
    select
        group_id,
        case
            when split_part(instrument_id, ':', 1) = 'EQUITY'
                 and split_part(instrument_id, ':', 2) in ('CN.SSE', 'CN.SZSE', 'CN.BSE') then 'CN_A_SHARE'
            when split_part(instrument_id, ':', 1) = 'EQUITY'
                 and split_part(instrument_id, ':', 2) like 'US.%' then 'US_EQUITY'
            when split_part(instrument_id, ':', 1) in ('FX_SPOT', 'FX_FORWARD') then 'FX'
            when split_part(instrument_id, ':', 1) = 'FUTURE' then 'FUTURE'
            when split_part(instrument_id, ':', 1) = 'CRYPTO' then 'CRYPTO'
            else 'OTHER'
        end as market_scope
      from local_watchlist_items
     where group_id is not null
), inferred as (
    select group_id, min(market_scope) as market_scope
      from classified
     group by group_id
    having count(distinct market_scope) = 1
)
update local_watchlist_groups as group_row
   set market_scope = inferred.market_scope
  from inferred
 where group_row.group_id = inferred.group_id
   and group_row.market_scope is null;

drop index if exists uq_local_watchlist_groups_owner_asset_name;

create unique index if not exists uq_local_watchlist_groups_owner_scope_name
    on local_watchlist_groups (owner_id, market_scope, lower(name));

create index if not exists idx_local_watchlist_groups_owner_scope
    on local_watchlist_groups (owner_id, market_scope, sort_order);
